// Package websubtest provides in-process WebSub servers for testing code
// that subscribes to or publishes topics.
//
// The hub and publisher here speak the real protocol rather than returning
// canned responses: [NewHub] runs an actual [websub.Hub], so a subscriber
// tested against it goes through discovery, subscription, verification of
// intent, and signed content distribution exactly as it would against a
// public hub. Nothing leaves the process.
//
//	func TestMySubscriber(t *testing.T) {
//		hub := websubtest.NewHub(t)
//		topic := websubtest.NewPublisher(t, hub, "application/atom+xml", "<feed/>")
//
//		sub, err := websub.NewSubscriber(callbackURL)
//		// ... mount sub, then:
//		active, err := sub.Subscribe(ctx, topic.URL())
//
//		topic.SetContent("application/atom+xml", "<feed>updated</feed>")
//		hub.Publish(t, topic.URL())
//	}
//
// Every constructor registers its own cleanup, so nothing needs closing by
// hand.
package websubtest

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// settleTimeout bounds how long the helpers wait for a hub's out of band
// work. It only ever elapses when something is actually broken.
const settleTimeout = 30 * time.Second

// Option configures a fake hub or publisher.
type Option interface{ apply(*config) }

type config struct {
	mode       websub.Mode
	hubOptions []websub.HubOption
	denyReason string
}

// WithMode selects which specification the fake hub applies. The default is
// [websub.ModeWebSub].
func WithMode(m websub.Mode) Option { return modeOption(m) }

type modeOption websub.Mode

func (o modeOption) apply(c *config) { c.mode = websub.Mode(o) }

// WithHubOptions passes options straight through to the underlying
// [websub.Hub], for tests that need a particular lease range, signature
// algorithm, or store.
func WithHubOptions(opts ...websub.HubOption) Option { return hubOptions(opts) }

type hubOptions []websub.HubOption

func (o hubOptions) apply(c *config) { c.hubOptions = append(c.hubOptions, o...) }

// DenyAll makes the hub refuse every subscription with the given reason, so
// a subscriber's denial handling can be tested.
func DenyAll(reason string) Option { return denyOption(reason) }

type denyOption string

func (o denyOption) apply(c *config) { c.denyReason = string(o) }

// FakeHub is a real hub on a local server.
type FakeHub struct {
	hub    *websub.Hub
	server *httptest.Server
}

// NewHub starts a hub on a local listener and stops it when the test ends.
func NewHub(t testing.TB, opts ...Option) *FakeHub {
	t.Helper()

	var cfg config
	for _, opt := range opts {
		opt.apply(&cfg)
	}

	// The hub is told its own URL, so the listener opens before the handler
	// is attached.
	server := httptest.NewUnstartedServer(nil)
	t.Cleanup(server.Close)

	hubOpts := append([]websub.HubOption{
		websub.WithMode(cfg.mode),
		// Tests should see a failure immediately rather than after a
		// backoff schedule.
		websub.WithDeliveryRetry(1, 0),
	}, cfg.hubOptions...)

	hub, err := websub.NewHub("http://"+server.Listener.Addr().String(), hubOpts...)
	if err != nil {
		t.Fatalf("websubtest: starting hub: %v", err)
	}
	if cfg.denyReason != "" {
		hub.AddValidator(func(*websub.HubSubscription) (bool, string) {
			return false, cfg.denyReason
		})
	}

	server.Config.Handler = hub
	server.Start()

	return &FakeHub{hub: hub, server: server}
}

// URL returns the hub's URL, for handing to a publisher or asserting on.
func (h *FakeHub) URL() string { return h.hub.URL() }

// Hub returns the underlying hub, for anything these helpers do not cover.
func (h *FakeHub) Hub() *websub.Hub { return h.hub }

// Publish distributes topic to every subscriber and waits for delivery.
//
// With no body the hub fetches the topic itself, which is what a real
// publisher's ping causes. Pass a content type and body to distribute
// content directly instead.
func (h *FakeHub) Publish(t testing.TB, topic string, content ...Content) {
	t.Helper()

	var contentType string
	var body []byte
	if len(content) > 0 {
		contentType, body = content[0].Type, []byte(content[0].Body)
	}

	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	if err := h.hub.Publish(ctx, topic, contentType, body); err != nil {
		t.Fatalf("websubtest: publishing %s: %v", topic, err)
	}
}

// Content is an explicit body to distribute, for [FakeHub.Publish].
type Content struct {
	Type string
	Body string
}

// Settle waits for the hub to finish the verification and delivery work it
// started while answering a request.
//
// A subscriber considers itself subscribed the moment it answers the hub's
// challenge, which is just before the hub has recorded the subscription.
// Call this between subscribing and publishing.
func (h *FakeHub) Settle(t testing.TB) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	if err := h.hub.Shutdown(ctx); err != nil {
		t.Fatalf("websubtest: waiting for the hub: %v", err)
	}
}

// Subscriptions returns what the hub currently holds for topic, after
// settling.
func (h *FakeHub) Subscriptions(t testing.TB, topic string) []websub.Subscription {
	t.Helper()
	h.Settle(t)

	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()

	subs, err := h.hub.Subscriptions(ctx, topic)
	if err != nil {
		t.Fatalf("websubtest: listing subscriptions for %s: %v", topic, err)
	}
	return subs
}

// FakePublisher serves a topic document that advertises a hub, so a
// subscriber under test can discover it the same way it would discover a
// real one.
type FakePublisher struct {
	publisher *websub.Publisher
	server    *httptest.Server
	hubURL    string

	// hub is set when the publisher points at a FakeHub, which lets Publish
	// wait for the delivery it triggers. It is nil for NewPublisherAt.
	hub *FakeHub

	mu          sync.Mutex
	contentType string
	body        string
	requests    int
}

// NewPublisher starts a topic on a local listener, advertising hub, and
// stops it when the test ends.
func NewPublisher(t testing.TB, hub *FakeHub, contentType, body string) *FakePublisher {
	t.Helper()

	p := NewPublisherAt(t, hub.URL(), contentType, body)
	p.hub = hub
	return p
}

// NewPublisherAt is [NewPublisher] for a hub that is not a [FakeHub], such
// as one the caller is testing.
func NewPublisherAt(t testing.TB, hubURL, contentType, body string) *FakePublisher {
	t.Helper()

	p := &FakePublisher{hubURL: hubURL, contentType: contentType, body: body}

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	p.server = server

	publisher, err := websub.NewPublisher(server.URL, websub.WithHubs(hubURL))
	if err != nil {
		t.Fatalf("websubtest: starting publisher: %v", err)
	}
	p.publisher = publisher

	mux.Handle("/", publisher.Middleware("/", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		ct, content := p.contentType, p.body
		p.requests++
		p.mu.Unlock()

		if ct != "" {
			w.Header().Set("Content-Type", ct)
		}
		w.Write([]byte(content))
	})))

	return p
}

// URL returns the topic URL, which is also the self URL it advertises.
func (p *FakePublisher) URL() string { return p.server.URL + "/" }

// Publisher returns the underlying publisher.
func (p *FakePublisher) Publisher() *websub.Publisher { return p.publisher }

// SetContent replaces what the topic serves. The next publish distributes
// it.
func (p *FakePublisher) SetContent(contentType, body string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.contentType, p.body = contentType, body
}

// Requests returns how many times the topic has been fetched, which is how
// to tell whether a subscriber performed discovery.
func (p *FakePublisher) Requests() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.requests
}

// Publish tells the hub the topic changed, exactly as a real publisher
// would. When the hub is a [FakeHub] it also waits for the delivery that
// notification triggers, so an assertion straight afterward is safe.
func (p *FakePublisher) Publish(t testing.TB) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), settleTimeout)
	defer cancel()
	if err := p.publisher.Publish(ctx, "/", "", nil); err != nil {
		t.Fatalf("websubtest: publishing: %v", err)
	}
	if p.hub != nil {
		p.hub.Settle(t)
	}
}
