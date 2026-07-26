package conformance

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// The fixtures here are hand written implementations of the other side of
// each exchange. They are deliberately independent of this package's own
// Subscriber and Hub, so a case never passes just because both ends make the
// same mistake.

// TestLease is the lease fakeHub grants.
const TestLease = 90 * time.Minute

// Notification is one content distribution request as a subscriber saw it.
type Notification struct {
	Topic       string
	ContentType string
	Body        string
}

// --- subscriber side fixtures ---------------------------------------------

// subscriberEnv is a real Subscriber mounted behind the router under test,
// with a fake hub and topic for it to talk to.
type subscriberEnv struct {
	Subscriber *websub.Subscriber
	Callback   string
	Hub        *fakeHub
	Topic      *fakeTopic
	Notified   chan Notification
}

func newSubscriberEnv(t *testing.T, cfg Config, mode websub.Mode, opts ...websub.SubscriberOption) *subscriberEnv {
	t.Helper()

	env := &subscriberEnv{
		Hub:      newFakeHub(t),
		Notified: make(chan Notification, 4),
	}
	env.Topic = newFakeTopic(t, env.Hub.URL())

	// The subscriber is built with the callback prefix it will be reachable
	// at, which means the server has to exist first.
	baseURL, attach := cfg.serveDeferred(t)
	env.Callback = baseURL + "/websub/"

	opts = append([]websub.SubscriberOption{websub.WithMode(mode)}, opts...)
	sub, err := websub.NewSubscriber(env.Callback, opts...)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	sub.OnNotify(func(s *websub.Subscription, contentType string, body []byte) {
		env.Notified <- Notification{s.Topic, contentType, string(body)}
	})

	env.Subscriber = sub
	attach(sub)
	return env
}

// SubscribeAndAwait subscribes and waits for the hub to finish verifying,
// both ends of it, so the caller can publish immediately afterward.
func (e *subscriberEnv) SubscribeAndAwait(t *testing.T, topic string, opts ...websub.SubscribeOption) *websub.Subscription {
	t.Helper()

	ctx := testContext(t)
	pending, err := e.Subscriber.Subscribe(ctx, topic, opts...)
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	active, err := e.Subscriber.Await(ctx, pending)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	e.Hub.AwaitSettled(t)
	return active
}

// ExpectNoNotification fails if content is delivered to the handler.
func (e *subscriberEnv) ExpectNoNotification(t *testing.T, why string) {
	t.Helper()
	select {
	case n := <-e.Notified:
		t.Fatalf("%s, but the handler ran with %q", why, n.Body)
	case <-time.After(100 * time.Millisecond):
	}
}

// ExpectNotification waits for one content distribution request.
func (e *subscriberEnv) ExpectNotification(t *testing.T) Notification {
	t.Helper()
	select {
	case n := <-e.Notified:
		return n
	case <-time.After(timeout):
		t.Fatal("timed out waiting for a notification")
		return Notification{}
	}
}

// fakeTopic is a document advertising a hub and its own canonical URL
// through Link headers.
type fakeTopic struct {
	server  *httptest.Server
	mu      sync.Mutex
	content string
}

func newFakeTopic(t *testing.T, hubURL string) *fakeTopic {
	t.Helper()

	topic := &fakeTopic{content: `<feed xmlns="http://www.w3.org/2005/Atom"></feed>`}
	topic.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		topic.mu.Lock()
		body := topic.content
		topic.mu.Unlock()

		w.Header().Add("Link", "<"+hubURL+`>; rel="hub"`)
		w.Header().Add("Link", "<"+topic.server.URL+`>; rel="self"`)
		w.Header().Set("Content-Type", "application/atom+xml")
		w.Write([]byte(body))
	}))
	t.Cleanup(topic.server.Close)
	return topic
}

func (f *fakeTopic) URL() string { return f.server.URL }

func (f *fakeTopic) SetContent(body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.content = body
}

// fakeHub is a hand written hub: it accepts subscription requests, performs
// the verification round trip out of band, and delivers content on demand.
type fakeHub struct {
	server *httptest.Server

	// Reject answers subscription requests with this status instead of
	// accepting them.
	Reject int

	// DenyReason sends a hub.mode=denied notification instead of verifying.
	DenyReason string

	// HoldVerification accepts subscription requests and never verifies
	// them, leaving subscriptions pending.
	HoldVerification bool

	settled chan string

	mu       sync.Mutex
	subs     map[string]*fakeHubSub
	lastPost url.Values
}

type fakeHubSub struct {
	callback string
	topic    string
	secret   string
}

func newFakeHub(t *testing.T) *fakeHub {
	t.Helper()

	h := &fakeHub{
		subs:    make(map[string]*fakeHubSub),
		settled: make(chan string, 16),
	}
	h.server = httptest.NewServer(h)
	t.Cleanup(h.server.Close)
	return h
}

func (h *fakeHub) URL() string { return h.server.URL }

func (h *fakeHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	h.mu.Lock()
	h.lastPost = r.PostForm
	h.mu.Unlock()

	if h.Reject != 0 {
		http.Error(w, "denied", h.Reject)
		return
	}

	sub := &fakeHubSub{
		callback: r.PostForm.Get("hub.callback"),
		topic:    r.PostForm.Get("hub.topic"),
		secret:   r.PostForm.Get("hub.secret"),
	}
	mode := r.PostForm.Get("hub.mode")
	w.WriteHeader(http.StatusAccepted)

	switch {
	case h.HoldVerification:
	case h.DenyReason != "":
		go h.deny(sub)
	default:
		go h.verify(mode, sub)
	}
}

func (h *fakeHub) verify(mode string, sub *fakeHubSub) {
	q := url.Values{
		"hub.mode":      {mode},
		"hub.topic":     {sub.topic},
		"hub.challenge": {"challenge-" + mode},
	}
	if mode == "subscribe" {
		q.Set("hub.lease_seconds", strconv.Itoa(int(TestLease.Seconds())))
	}

	resp, err := http.Get(sub.callback + "?" + q.Encode())
	if err != nil {
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || string(body) != q.Get("hub.challenge") {
		return
	}

	h.mu.Lock()
	if mode == "subscribe" {
		h.subs[sub.callback] = sub
	} else {
		delete(h.subs, sub.callback)
	}
	h.mu.Unlock()

	select {
	case h.settled <- sub.callback:
	default:
	}
}

func (h *fakeHub) deny(sub *fakeHubSub) {
	q := url.Values{
		"hub.mode":   {"denied"},
		"hub.topic":  {sub.topic},
		"hub.reason": {h.DenyReason},
	}
	resp, err := http.Get(sub.callback + "?" + q.Encode())
	if err == nil {
		resp.Body.Close()
	}
}

// AwaitSettled blocks until one verification round trip has completed. A
// subscriber considers itself verified as soon as it answers the challenge,
// which is just before the hub has recorded it.
func (h *fakeHub) AwaitSettled(t *testing.T) {
	t.Helper()
	select {
	case <-h.settled:
	case <-time.After(timeout):
		t.Fatal("the hub never finished a verification round trip")
	}
}

// Publish delivers content to every subscriber of topic, signing it when the
// subscription carries a secret.
func (h *fakeHub) Publish(t *testing.T, topic, contentType, body string) {
	t.Helper()

	h.mu.Lock()
	var targets []*fakeHubSub
	for _, sub := range h.subs {
		if sub.topic == topic {
			targets = append(targets, sub)
		}
	}
	h.mu.Unlock()

	if len(targets) == 0 {
		t.Fatalf("no verified subscribers for %s", topic)
	}

	for _, sub := range targets {
		req, err := http.NewRequest(http.MethodPost, sub.callback, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", contentType)
		req.Header.Add("Link", "<"+h.URL()+`>; rel="hub"`)
		req.Header.Add("Link", "<"+topic+`>; rel="self"`)
		if sub.secret != "" {
			signature, err := websub.Sign(websub.SHA256, sub.secret, []byte(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set(websub.SignatureHeader, signature)
		}

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("deliver to %s: %v", sub.callback, err)
		}
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			t.Errorf("subscriber answered delivery with %d, want 2xx", resp.StatusCode)
		}
	}
}

func (h *fakeHub) Has(callback string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.subs[callback]
	return ok
}

func (h *fakeHub) LastForm() url.Values {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lastPost
}

// --- hub side fixtures ----------------------------------------------------

// hubEnv is a real Hub mounted behind the router under test.
type hubEnv struct {
	Hub *websub.Hub
	URL string
}

func newHubEnv(t *testing.T, cfg Config, mode websub.Mode, opts ...websub.HubOption) *hubEnv {
	t.Helper()

	// The hub is told its own URL, so it is served before it is built.
	hubURL, attach := cfg.serveDeferred(t)

	opts = append([]websub.HubOption{
		websub.WithMode(mode),
		websub.WithDeliveryRetry(1, 0),
	}, opts...)

	hub, err := websub.NewHub(hubURL, opts...)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	attach(hub)

	t.Cleanup(func() {
		// Cleanups run after the test's own context is cancelled, so the
		// drain gets a fresh one.
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		if err := hub.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	return &hubEnv{Hub: hub, URL: hubURL}
}

// Post sends a form encoded request to the hub.
func (e *hubEnv) Post(t *testing.T, form url.Values) *http.Response {
	t.Helper()

	req, err := http.NewRequestWithContext(testContext(t), http.MethodPost, e.URL, strings.NewReader(form.Encode()))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("posting to the hub: %v", err)
	}
	t.Cleanup(func() { resp.Body.Close() })
	return resp
}

// Settle waits for the hub's out of band verification and delivery work.
func (e *hubEnv) Settle(t *testing.T) {
	t.Helper()
	if err := e.Hub.Shutdown(testContext(t)); err != nil {
		t.Fatalf("waiting for the hub: %v", err)
	}
}

// fakeSubscriber is a callback that confirms whatever it is asked to
// confirm and records what it receives.
type fakeSubscriber struct {
	server *httptest.Server

	// Confirm decides whether to echo the challenge. False makes
	// verification fail, which a hub must treat as a refusal.
	Confirm bool

	// DeliveryStatus is the status returned to content distribution
	// requests.
	DeliveryStatus int

	Verifications chan url.Values
	Deliveries    chan Delivery
}

// Delivery is one content distribution request as a subscriber saw it.
type Delivery struct {
	ContentType string
	Signature   string
	Links       []string
	Body        string
}

func newFakeSubscriber(t *testing.T) *fakeSubscriber {
	t.Helper()

	s := &fakeSubscriber{
		Confirm:        true,
		DeliveryStatus: http.StatusNoContent,
		Verifications:  make(chan url.Values, 8),
		Deliveries:     make(chan Delivery, 8),
	}
	s.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			q := r.URL.Query()
			select {
			case s.Verifications <- q:
			default:
			}
			if !s.Confirm {
				http.NotFound(w, r)
				return
			}
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.Write([]byte(q.Get("hub.challenge")))
			return
		}

		body, _ := io.ReadAll(r.Body)
		select {
		case s.Deliveries <- Delivery{
			ContentType: r.Header.Get("Content-Type"),
			Signature:   r.Header.Get(websub.SignatureHeader),
			Links:       r.Header.Values("Link"),
			Body:        string(body),
		}:
		default:
		}
		w.WriteHeader(s.DeliveryStatus)
	}))
	t.Cleanup(s.server.Close)
	return s
}

func (s *fakeSubscriber) Callback() string { return s.server.URL + "/cb" }

func (s *fakeSubscriber) ExpectVerification(t *testing.T) url.Values {
	t.Helper()
	select {
	case q := <-s.Verifications:
		return q
	case <-time.After(timeout):
		t.Fatal("no verification request arrived")
		return nil
	}
}

func (s *fakeSubscriber) ExpectDelivery(t *testing.T) Delivery {
	t.Helper()
	select {
	case d := <-s.Deliveries:
		return d
	case <-time.After(timeout):
		t.Fatal("no content distribution request arrived")
		return Delivery{}
	}
}

func (s *fakeSubscriber) ExpectNoDelivery(t *testing.T, why string) {
	t.Helper()
	select {
	case d := <-s.Deliveries:
		t.Fatalf("%s, but content was delivered: %q", why, d.Body)
	case <-time.After(100 * time.Millisecond):
	}
}

// subscribe walks a subscription all the way through verification.
func (e *hubEnv) subscribe(t *testing.T, sub *fakeSubscriber, topic string, extra url.Values) {
	t.Helper()

	form := url.Values{
		"hub.mode":     {"subscribe"},
		"hub.callback": {sub.Callback()},
		"hub.topic":    {topic},
	}
	for name, values := range extra {
		form[name] = values
	}

	resp := e.Post(t, form)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("subscription request answered %d, want 202", resp.StatusCode)
	}
	sub.ExpectVerification(t)
	e.Settle(t)
}
