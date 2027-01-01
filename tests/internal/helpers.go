// Package internal holds the fake hubs, subscribers, and topics that the core
// module's tests share. They are written by hand against the specification, so
// that neither side of an exchange is tested only against itself.
package internal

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

// TestLease is the lease [TestHub] grants.
const TestLease = 90 * time.Minute

// TestContext is cancelled when the test ends, or after ten seconds.
func TestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// NewTestSubscriber returns a Subscriber mounted on its own server, and the
// callback prefix it was built with.
func NewTestSubscriber(t *testing.T, onNotify func(*websub.Subscription, string, []byte), opts ...websub.SubscriberOption) (*websub.Subscriber, string) {
	t.Helper()

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	callback := server.URL + "/websub/"
	sub, err := websub.NewSubscriber(callback, opts...)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	if onNotify != nil {
		sub.OnNotify(onNotify)
	}
	mux.Handle("/websub/", sub)
	return sub, callback
}

// SubscribeAndAwait subscribes and waits for the hub to settle the request.
func SubscribeAndAwait(ctx context.Context, s *websub.Subscriber, topic string, opts ...websub.SubscribeOption) (*websub.Subscription, error) {
	pending, err := s.Subscribe(ctx, topic, opts...)
	if err != nil {
		return nil, err
	}
	return s.Await(ctx, pending)
}

// TestTopic is a document that advertises a hub and its own canonical URL
// through Link headers.
type TestTopic struct{ Server *httptest.Server }

// NewTestTopic serves a document naming hubURL as its hub.
func NewTestTopic(t *testing.T, hubURL string) *TestTopic {
	t.Helper()

	topic := &TestTopic{}
	topic.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", "<"+hubURL+`>; rel="hub"`)
		w.Header().Add("Link", "<"+topic.Server.URL+`>; rel="self"`)
		w.Header().Set("Content-Type", "application/atom+xml")
		w.Write([]byte(`<feed xmlns="http://www.w3.org/2005/Atom"></feed>`))
	}))
	t.Cleanup(topic.Server.Close)
	return topic
}

// URL is the topic's own URL, which it also advertises as rel=self.
func (tt *TestTopic) URL() string { return tt.Server.URL }

// TestHub is a hand written hub, deliberately independent of this package's
// own Hub implementation so the subscriber is tested against something other
// than itself.
type TestHub struct {
	// Server is what the hub listens on.
	Server *httptest.Server

	// reject responds to subscription requests with this status instead of
	// accepting them.
	Reject int

	// denyReason sends a hub.mode=denied notification instead of verifying.
	DenyReason string

	// holdVerification accepts subscription requests without ever sending
	// the verification request, leaving subscriptions pending.
	HoldVerification bool

	// settled reports each callback whose verification round trip finished.
	// A subscriber considers itself verified as soon as it answers the
	// challenge, which is a moment before the hub has recorded it, so tests
	// that then publish must wait for this.
	Settled chan string

	// Mu guards Subs and LastPost.
	Mu sync.Mutex
	// Subs is every verified subscription, by callback.
	Subs map[string]*TestHubSub // callback -> subscription
	// LastPost is the form of the latest request.
	LastPost url.Values
}

// TestHubSub is one subscription as [TestHub] holds it.
type TestHubSub struct {
	// Callback is where content is delivered.
	Callback string
	// Topic is what was subscribed to.
	Topic string
	// Secret signs deliveries, if set.
	Secret string
}

// NewTestHub starts a [TestHub] that is closed when the test ends.
func NewTestHub(t *testing.T) *TestHub {
	t.Helper()

	h := &TestHub{
		Subs:    make(map[string]*TestHubSub),
		Settled: make(chan string, 16),
	}
	h.Server = httptest.NewServer(h)
	t.Cleanup(h.Server.Close)
	return h
}

// URL is the hub URL.
func (h *TestHub) URL() string { return h.Server.URL }

// AwaitSettled blocks until the hub has finished one verification round trip.
func (h *TestHub) AwaitSettled(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-h.Settled:
	case <-ctx.Done():
		t.Fatal("hub never finished a verification round trip")
	}
}

// ServeHTTP accepts subscription requests and verifies them out of band.
func (h *TestHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	h.Mu.Lock()
	h.LastPost = r.PostForm
	h.Mu.Unlock()

	if h.Reject != 0 {
		http.Error(w, "denied", h.Reject)
		return
	}

	sub := &TestHubSub{
		Callback: r.PostForm.Get("hub.callback"),
		Topic:    r.PostForm.Get("hub.topic"),
		Secret:   r.PostForm.Get("hub.secret"),
	}
	mode := r.PostForm.Get("hub.mode")
	w.WriteHeader(http.StatusAccepted)

	if h.HoldVerification {
		return
	}
	if h.DenyReason != "" {
		go h.Deny(sub)
		return
	}
	go h.Verify(mode, sub)
}

// Verify performs the out of band verification of intent request, exactly as
// a real hub does after answering 202.
func (h *TestHub) Verify(mode string, sub *TestHubSub) {
	q := url.Values{
		"hub.mode":      {mode},
		"hub.topic":     {sub.Topic},
		"hub.challenge": {"challenge-" + mode},
	}
	if mode == "subscribe" {
		q.Set("hub.lease_seconds", strconv.Itoa(int(TestLease.Seconds())))
	}

	resp, err := http.Get(sub.Callback + "?" + q.Encode())
	if err != nil {
		return
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 || string(body) != q.Get("hub.challenge") {
		return
	}

	h.Mu.Lock()
	if mode == "subscribe" {
		h.Subs[sub.Callback] = sub
	} else {
		delete(h.Subs, sub.Callback)
	}
	h.Mu.Unlock()

	select {
	case h.Settled <- sub.Callback:
	default:
	}
}

// Deny sends the subscriber a denial notification.
func (h *TestHub) Deny(sub *TestHubSub) {
	q := url.Values{
		"hub.mode":   {"denied"},
		"hub.topic":  {sub.Topic},
		"hub.reason": {h.DenyReason},
	}
	resp, err := http.Get(sub.Callback + "?" + q.Encode())
	if err == nil {
		resp.Body.Close()
	}
}

// Publish delivers content to every subscriber of topic, signing it when the
// subscription carries a secret.
func (h *TestHub) Publish(t *testing.T, topic, contentType, body string) {
	t.Helper()

	h.Mu.Lock()
	targets := make([]*TestHubSub, 0, len(h.Subs))
	for _, sub := range h.Subs {
		if sub.Topic == topic {
			targets = append(targets, sub)
		}
	}
	h.Mu.Unlock()

	if len(targets) == 0 {
		t.Fatalf("no verified subscribers for %s", topic)
	}

	for _, sub := range targets {
		req, err := http.NewRequest(http.MethodPost, sub.Callback, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", contentType)
		req.Header.Add("Link", "<"+h.URL()+`>; rel="hub"`)
		req.Header.Add("Link", "<"+topic+`>; rel="self"`)
		if sub.Secret != "" {
			signature, err := websub.Sign(websub.SHA256, sub.Secret, []byte(body))
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set(websub.SignatureHeader, signature)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("deliver to %s: %v", sub.Callback, err)
		}
		resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			t.Errorf("subscriber answered delivery with %d, want 2xx", resp.StatusCode)
		}
	}
}

// Count reports whether callback holds a subscription, as 0 or 1.
func (h *TestHub) Count(callback string) int {
	h.Mu.Lock()
	defer h.Mu.Unlock()
	if _, ok := h.Subs[callback]; ok {
		return 1
	}
	return 0
}

// LastForm is the form of the latest request, or nil if there was none.
func (h *TestHub) LastForm() url.Values {
	h.Mu.Lock()
	defer h.Mu.Unlock()
	return h.LastPost
}
