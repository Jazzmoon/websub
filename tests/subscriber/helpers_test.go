package subscriber_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// newStoredSubscriber starts a subscriber over store behind server, standing
// in for one run of a process.
func newStoredSubscriber(t *testing.T, callback string, store websub.SubscriptionStore, current *atomic.Pointer[websub.Subscriber], opts ...websub.SubscriberOption) *websub.Subscriber {
	t.Helper()

	s, err := websub.NewSubscriber(callback, append(opts, websub.WithStore(store))...)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	current.Store(s)
	return s
}

// restartableServer serves whichever subscriber is current, so the callback
// URL stays the same from one run to the next.
func restartableServer(t *testing.T) (string, *atomic.Pointer[websub.Subscriber]) {
	t.Helper()

	current := new(atomic.Pointer[websub.Subscriber])
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current.Load().ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server.URL + "/websub/", current
}

// verifyIntent plays the hub's side of a verification request.
func verifyIntent(t *testing.T, sub websub.Subscription, mode string) int {
	t.Helper()

	q := url.Values{
		"hub.mode":          {mode},
		"hub.topic":         {sub.Topic},
		"hub.challenge":     {"challenge"},
		"hub.lease_seconds": {"3600"},
	}
	resp, err := http.Get(sub.Callback + "?" + q.Encode())
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

// countingStore records how many queries a load makes.
type countingStore struct {
	websub.SubscriptionStore
	perTopic atomic.Int32
}

func (c *countingStore) ListByTopic(ctx context.Context, topic string) ([]websub.Subscription, error) {
	c.perTopic.Add(1)
	return c.SubscriptionStore.ListByTopic(ctx, topic)
}

type brokenStore struct{ websub.SubscriptionStore }

func (brokenStore) ListExpiring(context.Context, time.Time) ([]websub.Subscription, error) {
	return nil, errors.New("down")
}

func (brokenStore) Save(context.Context, websub.Subscription) error { return errors.New("down") }

type unwritableStore struct{ websub.SubscriptionStore }

func (unwritableStore) Save(context.Context, websub.Subscription) error { return errors.New("down") }

func lapsedRecord(hub, callback string) websub.Subscription {
	return websub.Subscription{
		Topic:     "https://example.com/feed",
		Hub:       hub,
		Callback:  callback,
		Lease:     time.Hour,
		ExpiresAt: time.Now().Add(-24 * time.Hour),
		State:     websub.StateActive,
	}
}

// verifyingHub verifies every subscription with a one second lease, and fails
// unsubscribe requests.
func verifyingHub(t *testing.T, subscribes *atomic.Int32, verify bool) *httptest.Server {
	t.Helper()

	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("hub.mode") == "unsubscribe" {
			http.Error(w, "not now", http.StatusInternalServerError)
			return
		}
		subscribes.Add(1)
		q := url.Values{
			"hub.mode":          {"subscribe"},
			"hub.topic":         {r.FormValue("hub.topic")},
			"hub.challenge":     {"challenge"},
			"hub.lease_seconds": {"1"},
		}
		target := r.FormValue("hub.callback") + "?" + q.Encode()
		w.WriteHeader(http.StatusAccepted)
		if !verify {
			return
		}
		go func() {
			if resp, err := http.Get(target); err == nil {
				resp.Body.Close()
			}
		}()
	}))
	t.Cleanup(hub.Close)
	return hub
}

// scriptedHub accepts every request, records it, and verifies only the first
// verify of them.
type scriptedHub struct {
	*httptest.Server
	mu    sync.Mutex
	modes []string
}

func newScriptedHub(t *testing.T, lease string, verify int) *scriptedHub {
	t.Helper()

	h := &scriptedHub{}
	h.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h.mu.Lock()
		h.modes = append(h.modes, r.FormValue("hub.mode"))
		n := len(h.modes)
		h.mu.Unlock()

		q := url.Values{
			"hub.mode":          {r.FormValue("hub.mode")},
			"hub.topic":         {r.FormValue("hub.topic")},
			"hub.challenge":     {"challenge"},
			"hub.lease_seconds": {lease},
		}
		target := r.FormValue("hub.callback") + "?" + q.Encode()
		w.WriteHeader(http.StatusAccepted)
		if n <= verify {
			go func() {
				if resp, err := http.Get(target); err == nil {
					resp.Body.Close()
				}
			}()
		}
	}))
	t.Cleanup(h.Close)
	return h
}

func (h *scriptedHub) count(mode string) (n int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, m := range h.modes {
		if m == mode {
			n++
		}
	}
	return n
}

func stateOf(s *websub.Subscriber) websub.SubscriptionState {
	return s.Subscriptions()[0].State
}

// slowStore makes deletes take a while and counts those under way.
type slowStore struct {
	websub.SubscriptionStore
	busy atomic.Int32
}

func (s *slowStore) Delete(ctx context.Context, topic, callback string) error {
	s.busy.Add(1)
	defer s.busy.Add(-1)
	time.Sleep(300 * time.Millisecond)
	return s.SubscriptionStore.Delete(ctx, topic, callback)
}

// renewingHub grants short leases and counts subscription requests, so a
// test can tell a renewal from the original subscription.
type renewingHub struct {
	server *httptest.Server

	// leaseSeconds is what the hub grants. It is deliberately below any
	// sane real value; the subscriber must use what it is given.
	leaseSeconds int

	// failFirstRenewal makes the hub refuse one renewal, to exercise the
	// retry path.
	failFirstRenewal bool

	mu        sync.Mutex
	requests  int
	callbacks []string
	failed    bool
}

func newRenewingHub(t *testing.T) *renewingHub {
	t.Helper()

	h := &renewingHub{leaseSeconds: 1}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseForm(); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		callback := r.PostForm.Get("hub.callback")

		h.mu.Lock()
		h.requests++
		n := h.requests
		h.callbacks = append(h.callbacks, callback)
		refuse := h.failFirstRenewal && n == 2 && !h.failed
		if refuse {
			h.failed = true
		}
		lease := h.leaseSeconds
		h.mu.Unlock()

		if refuse {
			http.Error(w, "try again", http.StatusServiceUnavailable)
			return
		}

		w.WriteHeader(http.StatusAccepted)
		go func() {
			q := url.Values{
				"hub.mode":          {r.PostForm.Get("hub.mode")},
				"hub.topic":         {r.PostForm.Get("hub.topic")},
				"hub.challenge":     {"challenge"},
				"hub.lease_seconds": {strconv.Itoa(lease)},
			}
			resp, err := http.Get(callback + "?" + q.Encode())
			if err == nil {
				resp.Body.Close()
			}
		}()
	}))
	t.Cleanup(h.server.Close)
	return h
}

func (h *renewingHub) URL() string { return h.server.URL }

func (h *renewingHub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.requests
}

func (h *renewingHub) seenCallbacks() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.callbacks...)
}
