package websub

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Hub defaults. All are overridable by option.
const (
	DefaultMinLease           = 5 * time.Minute
	DefaultMaxLease           = 30 * 24 * time.Hour
	DefaultDeliveryAttempts   = 3
	DefaultDeliveryBackoff    = time.Second
	DefaultDeliveryConcurrent = 16
)

// Hub accepts subscriptions, verifies that subscribers meant to make them,
// and fans published content out to them.
//
// It is an [http.Handler] serving one endpoint, the hub URL itself, which
// takes both subscription requests and publish notifications:
//
//	hub, err := websub.NewHub("https://example.com/hub")
//	mux.Handle("/hub", hub)
//
// A Hub is safe for concurrent use.
type Hub struct {
	url string
	cfg hubConfig

	mu         sync.RWMutex
	validators []func(*HubSubscription) (bool, string)
	sniffers   map[string][]func(topic, contentType string, body []byte)

	// wg tracks verification and delivery work started from ServeHTTP, so
	// Shutdown can wait for it.
	wg sync.WaitGroup
}

// NewHub returns a Hub served at hubURL.
//
// The URL is required because every content distribution request has to
// carry a rel=hub Link header pointing back here, and the hub cannot infer
// its own public URL from an incoming request in the general case.
func NewHub(hubURL string, opts ...HubOption) (*Hub, error) {
	u, err := url.Parse(hubURL)
	if err != nil {
		return nil, fmt.Errorf("websub: parsing hub URL: %w", err)
	}
	if !u.IsAbs() || u.Host == "" {
		return nil, fmt.Errorf("websub: hub URL %q must be absolute", hubURL)
	}

	cfg := hubConfig{
		client:      &http.Client{Timeout: 30 * time.Second},
		logger:      defaultLogger(),
		userAgent:   defaultUserAgent + " (hub)",
		store:       NewMemoryStore(),
		algorithm:   DefaultSignatureAlgorithm,
		minLease:    DefaultMinLease,
		maxLease:    DefaultMaxLease,
		maxBodySize: DefaultMaxBodySize,
		attempts:    DefaultDeliveryAttempts,
		backoff:     DefaultDeliveryBackoff,
		concurrency: DefaultDeliveryConcurrent,
		now:         time.Now,
	}
	for _, opt := range opts {
		opt.applyHub(&cfg)
	}
	if !cfg.algorithm.Valid() {
		return nil, fmt.Errorf("websub: unsupported signature algorithm %q", string(cfg.algorithm))
	}
	if cfg.minLease > cfg.maxLease {
		return nil, fmt.Errorf("websub: minimum lease %v is longer than the maximum %v", cfg.minLease, cfg.maxLease)
	}

	return &Hub{
		url:      u.String(),
		cfg:      cfg,
		sniffers: make(map[string][]func(string, string, []byte)),
	}, nil
}

// URL returns the hub's own URL, as advertised to subscribers.
func (h *Hub) URL() string { return h.url }

// AddValidator registers a check run against every subscription request
// before the hub verifies it. Returning false denies the subscription, and
// the reason is passed on to the subscriber in the denial notification.
//
// Validators run in the order they were added, and the first denial wins.
// Use them for the policy this package cannot know: which topics this hub
// serves, whether a callback host is allowed, rate limits.
func (h *Hub) AddValidator(fn func(*HubSubscription) (ok bool, reason string)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.validators = append(h.validators, fn)
}

// AddSniffer registers a callback that sees content published to topic
// before it is distributed. An empty topic sees everything.
//
// Sniffers cannot change or block the content. They exist for hubs that
// also want to archive, index, or count what passes through.
func (h *Hub) AddSniffer(topic string, fn func(topic, contentType string, body []byte)) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.sniffers[topic] = append(h.sniffers[topic], fn)
}

// Topics returns every topic with at least one subscription.
func (h *Hub) Topics(ctx context.Context) ([]string, error) {
	return h.cfg.store.Topics(ctx)
}

// Subscriptions returns every subscription for topic.
func (h *Hub) Subscriptions(ctx context.Context, topic string) ([]Subscription, error) {
	return h.cfg.store.ListByTopic(ctx, topic)
}

// Shutdown waits for in-flight verification and delivery work to finish, or
// for ctx to end. It does not stop the HTTP server the hub is mounted on;
// stop that first, then call this.
func (h *Hub) Shutdown(ctx context.Context) error {
	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// ServeHTTP handles subscription requests and publish notifications. Both
// arrive as a POST to the hub URL and are told apart by hub.mode.
func (h *Hub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		w.Header().Set("Allow", "POST")
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}

	// A publisher posting content directly sends the content itself rather
	// than a form, and names its topic in a rel=self Link header.
	if !isFormPost(r) {
		h.servePublishedContent(w, r)
		return
	}

	if err := r.ParseForm(); err != nil {
		http.Error(w, "malformed form body", http.StatusBadRequest)
		return
	}

	switch mode := r.PostForm.Get(paramMode); mode {
	case modeSubscribe, modeUnsubscribe:
		h.serveSubscription(w, r, mode)
	case modePublish:
		h.servePublishPing(w, r)
	case "":
		http.Error(w, "missing "+paramMode, http.StatusBadRequest)
	default:
		http.Error(w, "unsupported "+paramMode+": "+mode, http.StatusBadRequest)
	}
}

// serveSubscription handles hub.mode=subscribe and hub.mode=unsubscribe.
//
// A malformed request is refused outright with a 4xx. A well formed one that
// policy rejects gets the 202 the spec requires, followed by a denial
// notification, because at that point the hub has accepted the request and
// is telling the subscriber the outcome.
//
// https://www.w3.org/TR/websub/#hub-verifies-intent
func (h *Hub) serveSubscription(w http.ResponseWriter, r *http.Request, mode string) {
	sub, err := h.parseSubscription(r)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if mode == modeSubscribe {
		if ok, reason := h.validate(sub); !ok {
			w.WriteHeader(http.StatusAccepted)
			h.background(func(ctx context.Context) { h.deny(ctx, sub.Callback, sub.Topic, reason) })
			return
		}
	}

	w.WriteHeader(http.StatusAccepted)
	h.background(func(ctx context.Context) { h.verify(ctx, mode, sub) })
}

// parseSubscription reads and checks the parameters of a subscription
// request.
func (h *Hub) parseSubscription(r *http.Request) (*HubSubscription, error) {
	form := r.PostForm
	callback, topic := form.Get(paramCallback), form.Get(paramTopic)

	if err := validateSubscriptionURL(paramCallback, callback); err != nil {
		return nil, err
	}
	if err := validateSubscriptionURL(paramTopic, topic); err != nil {
		return nil, err
	}

	secret := form.Get(paramSecret)
	if len(secret) > MaxSecretLength {
		return nil, fmt.Errorf("%s must be under %d bytes", paramSecret, MaxSecretLength)
	}

	lease, err := h.grantLease(form.Get(paramLease))
	if err != nil {
		return nil, err
	}

	sub := &HubSubscription{
		Subscription: Subscription{
			Topic:    topic,
			Hub:      h.url,
			Callback: callback,
			Secret:   secret,
			Lease:    lease,
			State:    StatePending,
		},
	}
	return sub, nil
}

func validateSubscriptionURL(param, value string) error {
	if value == "" {
		return errors.New("missing " + param)
	}
	u, err := url.Parse(value)
	if err != nil {
		return errors.New(param + " is not a valid URL")
	}
	if !u.IsAbs() || u.Host == "" {
		return errors.New(param + " must be an absolute URL")
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return errors.New(param + " must be http or https")
	}
	return nil
}

// grantLease decides the lease for a subscription. The subscriber's request
// is a preference; the hub clamps it to its own bounds. WebSub forbids
// perpetual leases, so a subscriber that omits the parameter still gets one.
func (h *Hub) grantLease(requested string) (time.Duration, error) {
	rules := h.cfg.mode.rules()

	if requested == "" {
		if rules.permanentSubscriptions {
			return 0, nil
		}
		return clamp(rules.defaultLease, h.cfg.minLease, h.cfg.maxLease), nil
	}

	seconds, err := strconv.Atoi(requested)
	if err != nil || seconds < 0 {
		return 0, fmt.Errorf("%s must be a positive integer", paramLease)
	}
	if seconds == 0 {
		if rules.permanentSubscriptions {
			return 0, nil
		}
		return 0, fmt.Errorf("%w: %s must be greater than zero", ErrLeaseOutOfRange, paramLease)
	}
	return clamp(time.Duration(seconds)*time.Second, h.cfg.minLease, h.cfg.maxLease), nil
}

func clamp(d, low, high time.Duration) time.Duration {
	return min(max(d, low), high)
}

func (h *Hub) validate(sub *HubSubscription) (bool, string) {
	h.mu.RLock()
	validators := h.validators
	h.mu.RUnlock()

	for _, fn := range validators {
		if ok, reason := fn(sub); !ok {
			if reason == "" {
				reason = "denied by hub policy"
			}
			return false, reason
		}
	}
	return true, ""
}

// verify performs the verification of intent round trip and, if the
// subscriber confirms, applies the subscription.
func (h *Hub) verify(ctx context.Context, mode string, sub *HubSubscription) {
	challenge := rand.Text()

	target, err := url.Parse(sub.Callback)
	if err != nil {
		return
	}
	q := target.Query()
	q.Set(paramMode, mode)
	q.Set(paramTopic, sub.Topic)
	q.Set(paramChallenge, challenge)
	if mode == modeSubscribe {
		q.Set(paramLease, strconv.Itoa(int(sub.Lease.Seconds())))
	}
	target.RawQuery = q.Encode()

	if err := h.challenge(ctx, target.String(), challenge); err != nil {
		h.cfg.logger.Info("websub: verification failed",
			"mode", mode, "topic", sub.Topic, "callback", sub.Callback, "err", err)
		return
	}

	if mode == modeSubscribe {
		sub.State = StateActive
		sub.CreatedAt = h.cfg.now()
		if sub.Lease > 0 {
			sub.ExpiresAt = sub.CreatedAt.Add(sub.Lease)
		}
		// Re-subscribing overrides the previous state rather than failing,
		// which the spec requires hubs to allow.
		if err := h.cfg.store.Save(ctx, sub.Subscription); err != nil {
			h.cfg.logger.Error("websub: saving subscription", "topic", sub.Topic, "err", err)
			return
		}
		h.cfg.hooks.subscribe(*sub)
		h.cfg.logger.Debug("websub: subscription active", "topic", sub.Topic, "callback", sub.Callback)
		return
	}

	if err := h.cfg.store.Delete(ctx, sub.Topic, sub.Callback); err != nil {
		h.cfg.logger.Error("websub: deleting subscription", "topic", sub.Topic, "err", err)
		return
	}
	sub.State = StateUnsubscribed
	h.cfg.hooks.unsubscribe(*sub)
	h.cfg.logger.Debug("websub: subscription removed", "topic", sub.Topic, "callback", sub.Callback)
}

// challenge sends the verification request and checks that the subscriber
// echoed the challenge back. Any response other than a 2xx echoing it counts
// as a failure.
func (h *Hub) challenge(ctx context.Context, target, want string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	req.Header.Set("User-Agent", h.cfg.userAgent)

	resp, err := h.cfg.client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("subscriber responded %s", resp.Status)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, int64(len(want))+1024))
	if err != nil {
		return err
	}
	if strings.TrimSpace(string(body)) != want {
		return errors.New("subscriber did not echo the challenge")
	}
	return nil
}

// deny tells a subscriber its subscription will not happen.
//
// https://www.w3.org/TR/websub/#subscriber-receives-denial
func (h *Hub) deny(ctx context.Context, callback, topic, reason string) {
	target, err := url.Parse(callback)
	if err != nil {
		return
	}
	q := target.Query()
	q.Set(paramMode, modeDenied)
	q.Set(paramTopic, topic)
	if reason != "" {
		q.Set(paramReason, reason)
	}
	target.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target.String(), nil)
	if err != nil {
		return
	}
	req.Header.Set("User-Agent", h.cfg.userAgent)

	h.cfg.logger.Info("websub: denying subscription", "topic", topic, "callback", callback, "reason", reason)
	resp, err := h.cfg.client.Do(req)
	if err != nil {
		return
	}
	resp.Body.Close()
}

// servePublishPing handles hub.mode=publish, where the publisher names a
// topic and the hub fetches the content itself.
func (h *Hub) servePublishPing(w http.ResponseWriter, r *http.Request) {
	topic := r.PostForm.Get(paramURL)
	if topic == "" {
		topic = r.PostForm.Get(paramTopic)
	}
	if err := validateSubscriptionURL(paramURL, topic); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	w.WriteHeader(http.StatusAccepted)
	h.background(func(ctx context.Context) {
		if err := h.Publish(ctx, topic, "", nil); err != nil {
			h.cfg.logger.Error("websub: publish failed", "topic", topic, "err", err)
		}
	})
}

// servePublishedContent handles a publisher posting content directly. The
// topic comes from the rel=self Link header, the same place a subscriber
// reads it during distribution.
func (h *Hub) servePublishedContent(w http.ResponseWriter, r *http.Request) {
	base, err := url.Parse(h.url)
	if err != nil {
		http.Error(w, "hub misconfigured", http.StatusInternalServerError)
		return
	}

	var topic string
	for _, link := range ParseLinkHeader(r.Header.Values("Link"), base) {
		if link.HasRel("self") {
			topic = link.URL
			break
		}
	}
	if topic == "" {
		http.Error(w, `posting content directly requires a Link header with rel="self"`, http.StatusBadRequest)
		return
	}

	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.cfg.maxBodySize))
	if err != nil {
		http.Error(w, "payload too large", http.StatusRequestEntityTooLarge)
		return
	}
	contentType := r.Header.Get("Content-Type")

	w.WriteHeader(http.StatusAccepted)
	h.background(func(ctx context.Context) {
		if err := h.Publish(ctx, topic, contentType, body); err != nil {
			h.cfg.logger.Error("websub: publish failed", "topic", topic, "err", err)
		}
	})
}

// Publish distributes content for topic to every subscriber.
//
// With an empty body the hub fetches topic itself and uses whatever content
// type the response carries, which is the WebSub flow. With a body, that
// content is distributed as given.
//
// Publish blocks until every delivery has been attempted and returns the
// failures joined together. Deliveries that fail are retried according to
// the hub's retry policy before being reported.
func (h *Hub) Publish(ctx context.Context, topic, contentType string, body []byte) error {
	if len(body) == 0 {
		fetched, fetchedType, err := h.fetchTopic(ctx, topic)
		if err != nil {
			return err
		}
		body, contentType = fetched, fetchedType
	}
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	h.cfg.hooks.publish(topic)
	h.notifySniffers(topic, contentType, body)

	subs, err := h.cfg.store.ListByTopic(ctx, topic)
	if err != nil {
		return fmt.Errorf("websub: listing subscribers for %s: %w", topic, err)
	}

	var (
		wg       sync.WaitGroup
		slots    = make(chan struct{}, h.cfg.concurrency)
		mu       sync.Mutex
		failures []error
	)
	now := h.cfg.now()
	for _, sub := range subs {
		if sub.Expired(now) {
			// Leases are enforced on delivery as well as by any sweep, so an
			// expired subscription never receives content.
			if err := h.cfg.store.Delete(ctx, sub.Topic, sub.Callback); err != nil {
				h.cfg.logger.Error("websub: removing expired subscription", "topic", sub.Topic, "err", err)
			}
			continue
		}

		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()

			if err := h.deliver(ctx, sub, topic, contentType, body); err != nil {
				mu.Lock()
				failures = append(failures, err)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()

	return errors.Join(failures...)
}

// fetchTopic retrieves a topic's current content, for the publishing flow
// where the publisher only names what changed.
func (h *Hub) fetchTopic(ctx context.Context, topic string) ([]byte, string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, topic, nil)
	if err != nil {
		return nil, "", fmt.Errorf("websub: fetching topic %s: %w", topic, err)
	}
	req.Header.Set("User-Agent", h.cfg.userAgent)

	resp, err := h.cfg.client.Do(req)
	if err != nil {
		return nil, "", fmt.Errorf("websub: fetching topic %s: %w", topic, err)
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, "", fmt.Errorf("websub: fetching topic %s: %s", topic, resp.Status)
	}
	body, err := io.ReadAll(http.MaxBytesReader(nil, resp.Body, h.cfg.maxBodySize))
	if err != nil {
		return nil, "", fmt.Errorf("websub: reading topic %s: %w", topic, err)
	}
	return body, resp.Header.Get("Content-Type"), nil
}

// deliver sends one content distribution request, retrying on failure.
//
// https://www.w3.org/TR/websub/#content-distribution
func (h *Hub) deliver(ctx context.Context, sub Subscription, topic, contentType string, body []byte) error {
	var last error
	for attempt := range h.cfg.attempts {
		if attempt > 0 {
			delay := h.cfg.backoff << (attempt - 1)
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return errors.Join(last, ctx.Err())
			}
		}

		last = h.deliverOnce(ctx, sub, topic, contentType, body)
		if last == nil {
			return nil
		}
		h.cfg.hooks.deliveryFailure(HubSubscription{Subscription: sub, Failures: attempt + 1}, last)
		h.cfg.logger.Warn("websub: delivery failed",
			"topic", topic, "callback", sub.Callback, "attempt", attempt+1, "err", last)
	}
	return last
}

func (h *Hub) deliverOnce(ctx context.Context, sub Subscription, topic, contentType string, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, sub.Callback, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("websub: building delivery to %s: %w", sub.Callback, err)
	}
	req.Header.Set("Content-Type", contentType)
	req.Header.Set("User-Agent", h.cfg.userAgent)
	req.Header.Add("Link", "<"+h.url+`>; rel="hub"`)
	req.Header.Add("Link", "<"+topic+`>; rel="self"`)

	if sub.Secret != "" {
		signature, err := Sign(h.cfg.algorithm, sub.Secret, body)
		if err != nil {
			return fmt.Errorf("websub: signing delivery to %s: %w", sub.Callback, err)
		}
		req.Header.Set(SignatureHeader, signature)
	}

	resp, err := h.cfg.client.Do(req)
	if err != nil {
		return fmt.Errorf("websub: delivering to %s: %w", sub.Callback, err)
	}
	defer resp.Body.Close()
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("websub: %s answered delivery with %s", sub.Callback, resp.Status)
	}
	return nil
}

func (h *Hub) notifySniffers(topic, contentType string, body []byte) {
	h.mu.RLock()
	fns := append(append([]func(string, string, []byte){}, h.sniffers[""]...), h.sniffers[topic]...)
	h.mu.RUnlock()

	for _, fn := range fns {
		fn(topic, contentType, body)
	}
}

// background runs work started by a request after that request has been
// answered: verifying intent, and delivering content.
//
// It deliberately does not derive from the request's context, not even with
// [context.WithoutCancel]. A subscription request is answered with 202 long
// before the verification round trip finishes, and servers that pool request
// state reuse it the moment the handler returns. fasthttp, which fiber runs
// on, recycles its request context that way, so reading values off it here
// would be a use after free. The work is genuinely detached from the
// request, and its context says so.
//
// [Hub.Shutdown] is what bounds this work instead.
func (h *Hub) background(fn func(context.Context)) {
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		fn(context.Background())
	}()
}

func isFormPost(r *http.Request) bool {
	ct := mediaType(r.Header.Get("Content-Type"))
	return ct == "application/x-www-form-urlencoded" || ct == "multipart/form-data"
}
