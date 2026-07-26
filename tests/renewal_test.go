package tests

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// Automatic lease renewal. A WebSub lease is finite and hubs are required to
// enforce it, so a subscription nobody renews stops delivering with no error
// anywhere. These cases use very short leases so renewal happens in
// milliseconds rather than days.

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

// waitFor polls until cond holds, which beats sleeping for a fixed time that
// is either flaky or slow.
func waitFor(t *testing.T, why string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", why)
}

func TestLeaseIsRenewedBeforeExpiry(t *testing.T) {
	t.Parallel()

	hub := newRenewingHub(t)
	sub, _ := newTestSubscriber(t, nil, websub.WithRenewAt(0.1))
	t.Cleanup(func() { sub.Close() })

	ctx := testContext(t)
	active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if active.Lease != time.Second {
		t.Fatalf("lease = %v, want the 1s the hub granted", active.Lease)
	}

	waitFor(t, "the subscription to be renewed", func() bool { return hub.count() >= 2 })

	// A renewal must reuse the same callback, because that is what makes the
	// hub treat it as overriding the existing subscription rather than
	// creating a second one.
	callbacks := hub.seenCallbacks()
	for i, callback := range callbacks {
		if callback != active.Callback {
			t.Fatalf("request %d used callback %q, want %q", i, callback, active.Callback)
		}
	}

	// And the subscription is still active afterward, with its expiry
	// pushed out.
	waitFor(t, "the renewal to be verified", func() bool {
		for _, s := range sub.Subscriptions() {
			if s.State == websub.StateActive && s.ExpiresAt.After(active.ExpiresAt) {
				return true
			}
		}
		return false
	})
}

func TestRenewalIsRetriedAfterFailure(t *testing.T) {
	t.Parallel()

	hub := newRenewingHub(t)
	hub.failFirstRenewal = true

	sub, _ := newTestSubscriber(t, nil, websub.WithRenewAt(0.1))
	t.Cleanup(func() { sub.Close() })

	ctx := testContext(t)
	active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	// The first renewal is refused, so the subscription stays active on its
	// existing lease and another attempt follows.
	waitFor(t, "the renewal to be retried after a failure", func() bool { return hub.count() >= 3 })

	for _, s := range sub.Subscriptions() {
		if s.Callback == active.Callback && s.State == websub.StateDenied {
			t.Error("a failed renewal marked the subscription denied, want it left active")
		}
	}
}

func TestWithoutAutoRenew(t *testing.T) {
	t.Parallel()

	hub := newRenewingHub(t)
	sub, _ := newTestSubscriber(t, nil, websub.WithoutAutoRenew())
	t.Cleanup(func() { sub.Close() })

	ctx := testContext(t)
	if _, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL())); err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	// The lease is one second, so well past it there must still have been
	// only the original request.
	time.Sleep(1500 * time.Millisecond)
	if got := hub.count(); got != 1 {
		t.Errorf("the hub saw %d requests, want only the original subscription", got)
	}
}

func TestUnsubscribeStopsRenewal(t *testing.T) {
	t.Parallel()

	hub := newRenewingHub(t)
	hub.leaseSeconds = 2

	sub, _ := newTestSubscriber(t, nil, websub.WithRenewAt(0.5))
	t.Cleanup(func() { sub.Close() })

	ctx := testContext(t)
	active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := sub.Unsubscribe(ctx, active); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if _, err := sub.Await(ctx, active); err != nil {
		t.Fatalf("Await: %v", err)
	}

	// Two requests so far: the subscribe and the unsubscribe. A renewal
	// firing afterward would resurrect a subscription that was torn down.
	after := hub.count()
	time.Sleep(1500 * time.Millisecond)
	if got := hub.count(); got != after {
		t.Errorf("the hub saw %d more requests after unsubscribing, want none", got-after)
	}
}

func TestPermanentSubscriptionIsNotRenewed(t *testing.T) {
	t.Parallel()

	hub := newRenewingHub(t)
	hub.leaseSeconds = 0

	// Under 0.4 a subscription with no lease never expires, so there is
	// nothing to renew and no timer to leak.
	sub, _ := newTestSubscriber(t, nil, websub.WithMode(websub.ModePuSH04), websub.WithRenewAt(0.1))
	t.Cleanup(func() { sub.Close() })

	ctx := testContext(t)
	active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if !active.ExpiresAt.IsZero() {
		t.Fatalf("ExpiresAt = %v, want zero", active.ExpiresAt)
	}

	time.Sleep(500 * time.Millisecond)
	if got := hub.count(); got != 1 {
		t.Errorf("the hub saw %d requests, want only the original subscription", got)
	}
}

func TestRenewAtIsValidated(t *testing.T) {
	t.Parallel()

	for _, fraction := range []float64{0, 1, -0.5, 1.5} {
		_, err := websub.NewSubscriber("https://example.com/websub/", websub.WithRenewAt(fraction))
		if err == nil {
			t.Errorf("WithRenewAt(%v) was accepted", fraction)
		}
	}
}
