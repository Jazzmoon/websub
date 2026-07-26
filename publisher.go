package websub

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Publisher advertises a topic's hub to discovering subscribers and tells
// that hub when the topic changes.
//
// A publisher does not serve content itself. Your own handler does that;
// [Publisher.Advertise] gives you the headers it needs to carry, and
// [Publisher.Middleware] attaches them for you.
//
// A Publisher is safe for concurrent use.
type Publisher struct {
	base *url.URL
	cfg  publisherConfig
}

// NewPublisher returns a Publisher for content served under baseURL.
//
// Topic URLs passed to its methods may be relative, in which case they
// resolve against baseURL. That keeps the canonical URL in one place rather
// than repeated at every call site.
//
// At least one hub is required, through [WithHubs], since a publisher with
// no hub has nothing to advertise or notify.
func NewPublisher(baseURL string, opts ...PublisherOption) (*Publisher, error) {
	u, err := url.Parse(baseURL)
	if err != nil {
		return nil, fmt.Errorf("websub: parsing base URL: %w", err)
	}
	if !u.IsAbs() || u.Host == "" {
		return nil, fmt.Errorf("websub: base URL %q must be absolute", baseURL)
	}

	cfg := publisherConfig{
		client:    &http.Client{Timeout: 30 * time.Second},
		logger:    defaultLogger(),
		userAgent: defaultUserAgent,
	}
	for _, opt := range opts {
		opt.applyPublisher(&cfg)
	}
	if len(cfg.hubs) == 0 {
		return nil, errors.New("websub: a publisher needs at least one hub, see WithHubs")
	}

	return &Publisher{base: u, cfg: cfg}, nil
}

// Hubs returns the hubs this publisher advertises and notifies.
func (p *Publisher) Hubs() []string {
	return append([]string(nil), p.cfg.hubs...)
}

// TopicURL resolves topic against the publisher's base URL and returns the
// canonical, absolute form. This is the value advertised as rel=self, and it
// is what subscribers send back as hub.topic.
func (p *Publisher) TopicURL(topic string) string {
	ref, err := url.Parse(topic)
	if err != nil {
		return topic
	}
	return p.base.ResolveReference(ref).String()
}

// Advertise returns the Link headers a response for topic must carry so a
// subscriber can discover where to subscribe: one rel=hub per configured
// hub, and exactly one rel=self holding the canonical topic URL.
//
// https://www.w3.org/TR/websub/#discovery
func (p *Publisher) Advertise(topic string) http.Header {
	h := make(http.Header, 1)
	for _, hub := range p.cfg.hubs {
		h.Add("Link", "<"+hub+`>; rel="hub"`)
	}
	h.Add("Link", "<"+p.TopicURL(topic)+`>; rel="self"`)
	return h
}

// Middleware returns a handler that adds the discovery headers for topic to
// everything next writes.
//
//	http.Handle("/feed", publisher.Middleware("/feed", feedHandler))
func (p *Publisher) Middleware(topic string, next http.Handler) http.Handler {
	advertised := p.Advertise(topic)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := w.Header()
		for name, values := range advertised {
			for _, value := range values {
				header.Add(name, value)
			}
		}
		next.ServeHTTP(w, r)
	})
}

// Publish tells every configured hub that topic has new content.
//
// With an empty body this is a ping: the hub fetches the topic itself, which
// is the mechanism WebSub describes and the one to prefer. With a body, the
// content is posted to the hub directly, which some hubs accept as an
// optimization and which PubSubHubbub 0.4 deployments use to publish
// resources the hub cannot reach.
//
// Every hub is notified even if an earlier one fails. The returned error
// joins whatever went wrong, so [errors.Is] still works against it.
func (p *Publisher) Publish(ctx context.Context, topic, contentType string, body []byte) error {
	canonical := p.TopicURL(topic)

	var errs []error
	for _, hub := range p.cfg.hubs {
		var err error
		if len(body) == 0 {
			err = p.ping(ctx, hub, canonical)
		} else {
			err = p.postContent(ctx, hub, canonical, contentType, body)
		}
		if err != nil {
			p.cfg.logger.Error("websub: publish failed", "hub", hub, "topic", canonical, "err", err)
			errs = append(errs, err)
			continue
		}
		p.cfg.logger.Debug("websub: published", "hub", hub, "topic", canonical)
	}
	return errors.Join(errs...)
}

// ping notifies a hub that it should refetch the topic.
//
// WebSub leaves this mechanism unspecified and points at what public hubs
// already do, which is hub.mode=publish with hub.url. hub.topic is sent
// alongside it because a number of hubs read that name instead, and sending
// both costs nothing.
//
// https://www.w3.org/TR/websub/#publishing
func (p *Publisher) ping(ctx context.Context, hub, topic string) error {
	form := url.Values{
		paramMode:  {modePublish},
		paramURL:   {topic},
		paramTopic: {topic},
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hub, strings.NewReader(form.Encode()))
	if err != nil {
		return fmt.Errorf("websub: building publish request: %w", err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	return p.send(req, hub, topic)
}

// postContent sends the updated content to the hub in the request body. The
// topic it belongs to travels in the rel=self Link header, the same way a
// hub identifies content when it distributes it.
func (p *Publisher) postContent(ctx context.Context, hub, topic, contentType string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, hub, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("websub: building publish request: %w", err)
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}
	req.Header.Set("Content-Type", contentType)
	for _, value := range p.Advertise(topic)["Link"] {
		req.Header.Add("Link", value)
	}
	return p.send(req, hub, topic)
}

func (p *Publisher) send(req *http.Request, hub, topic string) error {
	req.Header.Set("User-Agent", p.cfg.userAgent)

	resp, err := p.cfg.client.Do(req)
	if err != nil {
		return fmt.Errorf("websub: notifying hub %s about %s: %w", hub, topic, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		detail, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("websub: hub %s rejected publish of %s: %s: %s",
			hub, topic, resp.Status, strings.TrimSpace(string(detail)))
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	return nil
}
