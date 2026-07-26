// Package tests holds the black box test suite for the core module. It only
// touches the exported API, which is the same surface the adapter modules
// wrap, so these cases can be replayed through an adapter unchanged.
package tests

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

const testLease = 90 * time.Minute

type notification struct {
	topic       string
	contentType string
	body        string
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// newTestSubscriber returns a Subscriber mounted on its own server, and the
// callback prefix it was built with.
func newTestSubscriber(t *testing.T, onNotify func(*websub.Subscription, string, []byte), opts ...websub.SubscriberOption) (*websub.Subscriber, string) {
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

func subscribeAndAwait(ctx context.Context, s *websub.Subscriber, topic string, opts ...websub.SubscribeOption) (*websub.Subscription, error) {
	pending, err := s.Subscribe(ctx, topic, opts...)
	if err != nil {
		return nil, err
	}
	return s.Await(ctx, pending)
}

// testTopic is a document that advertises a hub and its own canonical URL
// through Link headers.
type testTopic struct{ server *httptest.Server }

func newTestTopic(t *testing.T, hubURL string) *testTopic {
	t.Helper()

	topic := &testTopic{}
	topic.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", "<"+hubURL+`>; rel="hub"`)
		w.Header().Add("Link", "<"+topic.server.URL+`>; rel="self"`)
		w.Header().Set("Content-Type", "application/atom+xml")
		w.Write([]byte(`<feed xmlns="http://www.w3.org/2005/Atom"></feed>`))
	}))
	t.Cleanup(topic.server.Close)
	return topic
}

func (tt *testTopic) URL() string { return tt.server.URL }

// testHub is a hand written hub, deliberately independent of this package's
// own Hub implementation so the subscriber is tested against something other
// than itself.
type testHub struct {
	server *httptest.Server

	// reject responds to subscription requests with this status instead of
	// accepting them.
	reject int

	// denyReason sends a hub.mode=denied notification instead of verifying.
	denyReason string

	// holdVerification accepts subscription requests without ever sending
	// the verification request, leaving subscriptions pending.
	holdVerification bool

	// settled reports each callback whose verification round trip finished.
	// A subscriber considers itself verified as soon as it answers the
	// challenge, which is a moment before the hub has recorded it, so tests
	// that then publish must wait for this.
	settled chan string

	mu       sync.Mutex
	subs     map[string]*testHubSub // callback -> subscription
	lastPost url.Values
}

type testHubSub struct {
	callback string
	topic    string
	secret   string
}

func newTestHub(t *testing.T) *testHub {
	t.Helper()

	h := &testHub{
		subs:    make(map[string]*testHubSub),
		settled: make(chan string, 16),
	}
	h.server = httptest.NewServer(h)
	t.Cleanup(h.server.Close)
	return h
}

func (h *testHub) URL() string { return h.server.URL }

// awaitSettled blocks until the hub has finished one verification round trip.
func (h *testHub) awaitSettled(t *testing.T, ctx context.Context) {
	t.Helper()
	select {
	case <-h.settled:
	case <-ctx.Done():
		t.Fatal("hub never finished a verification round trip")
	}
}

func (h *testHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if err := r.ParseForm(); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	h.mu.Lock()
	h.lastPost = r.PostForm
	h.mu.Unlock()

	if h.reject != 0 {
		http.Error(w, "denied", h.reject)
		return
	}

	sub := &testHubSub{
		callback: r.PostForm.Get("hub.callback"),
		topic:    r.PostForm.Get("hub.topic"),
		secret:   r.PostForm.Get("hub.secret"),
	}
	mode := r.PostForm.Get("hub.mode")
	w.WriteHeader(http.StatusAccepted)

	if h.holdVerification {
		return
	}
	if h.denyReason != "" {
		go h.deny(sub)
		return
	}
	go h.verify(mode, sub)
}

// verify performs the out of band verification of intent request, exactly as
// a real hub does after answering 202.
func (h *testHub) verify(mode string, sub *testHubSub) {
	q := url.Values{
		"hub.mode":      {mode},
		"hub.topic":     {sub.topic},
		"hub.challenge": {"challenge-" + mode},
	}
	if mode == "subscribe" {
		q.Set("hub.lease_seconds", strconv.Itoa(int(testLease.Seconds())))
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

func (h *testHub) deny(sub *testHubSub) {
	q := url.Values{
		"hub.mode":   {"denied"},
		"hub.topic":  {sub.topic},
		"hub.reason": {h.denyReason},
	}
	resp, err := http.Get(sub.callback + "?" + q.Encode())
	if err == nil {
		resp.Body.Close()
	}
}

// publish delivers content to every subscriber of topic, signing it when the
// subscription carries a secret.
func (h *testHub) publish(t *testing.T, topic, contentType, body string) {
	t.Helper()

	h.mu.Lock()
	targets := make([]*testHubSub, 0, len(h.subs))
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

func (h *testHub) count(callback string) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	if _, ok := h.subs[callback]; ok {
		return 1
	}
	return 0
}

func (h *testHub) lastForm() url.Values {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.lastPost
}
