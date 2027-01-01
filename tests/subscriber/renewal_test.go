package subscriber_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

// A hub outage that outlasts the lease must not end a stored subscription.
func TestSubscriptionRecoversFromOutageLongerThanLease(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	var down atomic.Bool
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		form := url.Values{
			"hub.mode":          {"subscribe"},
			"hub.topic":         {r.FormValue("hub.topic")},
			"hub.challenge":     {"challenge"},
			"hub.lease_seconds": {"1"},
		}
		target := r.FormValue("hub.callback") + "?" + form.Encode()
		w.WriteHeader(http.StatusAccepted)
		go func() {
			if resp, err := http.Get(target); err == nil {
				resp.Body.Close()
			}
		}()
	}))
	t.Cleanup(hub.Close)
	store := websub.NewMemoryStore()
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithStore(store))
	t.Cleanup(func() { sub.Close() })

	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	state := func() websub.SubscriptionState { return sub.Subscriptions()[0].State }

	down.Store(true)
	internal.WaitFor(t, "the lease to lapse", func() bool { return state() == websub.StatePending })
	if _, err := store.Get(ctx, active.Topic, active.Callback); err != nil {
		t.Errorf("record was dropped during the outage: %v", err)
	}

	down.Store(false)
	internal.WaitFor(t, "the subscription to return", func() bool { return state() == websub.StateActive })
}

// A renewal that is accepted and never verified must not leave a subscription
// looking active on a lease that has ended.
func TestUnverifiedRenewalLapses(t *testing.T) {
	t.Parallel()

	for name, opts := range map[string][]websub.SubscriberOption{
		"stored":   {websub.WithStore(websub.NewMemoryStore())},
		"unstored": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := internal.TestContext(t)
			hub := newScriptedHub(t, "1", 1)
			sub, _ := internal.NewTestSubscriber(t, nil, opts...)
			t.Cleanup(func() { sub.Close() })
			if _, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL)); err != nil {
				t.Fatalf("subscribe: %v", err)
			}

			want := websub.StatePending
			if opts == nil {
				want = websub.StateExpired
			}
			internal.WaitFor(t, "the lease to lapse", func() bool { return stateOf(sub) == want })
			if opts != nil {
				before := hub.count("subscribe")
				internal.WaitFor(t, "further attempts", func() bool { return hub.count("subscribe") > before })
			}
		})
	}
}

// A renewal waiting its turn must not undo a Forget or an Unsubscribe.
func TestQueuedRenewalDoesNotReviveSubscription(t *testing.T) {
	t.Parallel()

	for _, end := range []string{"forget", "unsubscribe"} {
		t.Run(end, func(t *testing.T) {
			t.Parallel()

			ctx := internal.TestContext(t)
			hub := newScriptedHub(t, "4", 1)
			// Renewal falls due at 1s and the limit holds it until 2s.
			sub, _ := internal.NewTestSubscriber(t, nil, websub.WithRateLimit(0.5), websub.WithRenewAt(0.25))
			t.Cleanup(func() { sub.Close() })
			active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
			if err != nil {
				t.Fatalf("subscribe: %v", err)
			}

			time.Sleep(1400 * time.Millisecond)
			if end == "forget" {
				sub.Forget(active)
			} else if err := sub.Unsubscribe(ctx, active); err != nil {
				t.Fatalf("Unsubscribe: %v", err)
			}
			time.Sleep(time.Second)

			if n := hub.count("subscribe"); n != 1 {
				t.Errorf("hub got %d subscribe requests, want only the first", n)
			}
			if end == "unsubscribe" {
				if code := verifyIntent(t, *active, "unsubscribe"); code != http.StatusOK {
					t.Errorf("unsubscribe verification = %d, want 200", code)
				}
			}
		})
	}
}

// Await started during a renewal must wake even if the renewal is sent again.
func TestAwaitSurvivesRenewalRetry(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := newScriptedHub(t, "4", 1)
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithRenewAt(0.25))
	t.Cleanup(func() { sub.Close() })
	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	internal.WaitFor(t, "a renewal", func() bool { return hub.count("subscribe") == 2 })
	done := make(chan error, 1)
	go func() {
		_, err := sub.Await(ctx, active)
		done <- err
	}()
	internal.WaitFor(t, "the renewal to be sent again", func() bool { return hub.count("subscribe") == 3 })
	verifyIntent(t, *active, "subscribe")

	select {
	case err := <-done:
		if err != nil {
			t.Errorf("Await: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Error("Await never returned")
	}
}

// A subscription whose renewals keep being refused must end with its lease.
func TestRefusedRenewalsExpireSubscription(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	var requests atomic.Int32
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) > 1 {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		q := url.Values{"hub.mode": {"subscribe"}, "hub.topic": {r.FormValue("hub.topic")}, "hub.challenge": {"c"}, "hub.lease_seconds": {"1"}}
		target := r.FormValue("hub.callback") + "?" + q.Encode()
		w.WriteHeader(http.StatusAccepted)
		go func() {
			if resp, err := http.Get(target); err == nil {
				resp.Body.Close()
			}
		}()
	}))
	t.Cleanup(hub.Close)
	sub, _ := internal.NewTestSubscriber(t, nil)
	t.Cleanup(func() { sub.Close() })

	if _, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	internal.WaitFor(t, "the subscription to expire", func() bool { return sub.Subscriptions()[0].State == websub.StateExpired })
}

// A renewal held in the queue until its lease has ended is a lapse, not a
// renewal.
func TestRenewalQueuedPastItsLease(t *testing.T) {
	t.Parallel()

	for name, opts := range map[string][]websub.SubscriberOption{
		"stored":   {websub.WithStore(websub.NewMemoryStore())},
		"unstored": nil,
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := internal.TestContext(t)
			hub := newScriptedHub(t, "1", 1)
			// The next turn comes well after the one second lease ends.
			sub, _ := internal.NewTestSubscriber(t, nil, append(opts, websub.WithRateLimit(0.4))...)
			t.Cleanup(func() { sub.Close() })
			active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
			if err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			time.Sleep(3200 * time.Millisecond)

			if opts == nil {
				if n := hub.count("subscribe"); n != 1 || stateOf(sub) != websub.StateExpired {
					t.Errorf("requests = %d, state = %v; want 1 and expired", n, stateOf(sub))
				}
				return
			}
			verifyIntent(t, *active, "subscribe")
			if n := hub.count("subscribe"); n != 2 || stateOf(sub) != websub.StateActive {
				t.Errorf("requests = %d, state = %v; want 2 and active", n, stateOf(sub))
			}
		})
	}
}

// A retry that fails says nothing about the earlier request the hub accepted.
func TestLateVerificationAfterFailedRetry(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	var requests atomic.Int32
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch requests.Add(1) {
		case 1:
			q := url.Values{"hub.mode": {"subscribe"}, "hub.topic": {r.FormValue("hub.topic")}, "hub.challenge": {"c"}, "hub.lease_seconds": {"4"}}
			target := r.FormValue("hub.callback") + "?" + q.Encode()
			w.WriteHeader(http.StatusAccepted)
			go func() {
				if resp, err := http.Get(target); err == nil {
					resp.Body.Close()
				}
			}()
		case 2:
			w.WriteHeader(http.StatusAccepted)
		default:
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	t.Cleanup(hub.Close)
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithRenewAt(0.25))
	t.Cleanup(func() { sub.Close() })
	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	internal.WaitFor(t, "a failed retry", func() bool { return requests.Load() >= 3 })
	time.Sleep(100 * time.Millisecond)
	if code := verifyIntent(t, *active, "subscribe"); code != http.StatusOK {
		t.Errorf("late verification = %d, want 200", code)
	}
}

func TestLeaseIsRenewedBeforeExpiry(t *testing.T) {
	t.Parallel()

	hub := newRenewingHub(t)
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithRenewAt(0.1))
	t.Cleanup(func() { sub.Close() })

	ctx := internal.TestContext(t)
	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if active.Lease != time.Second {
		t.Fatalf("lease = %v, want the 1s the hub granted", active.Lease)
	}

	internal.WaitFor(t, "the subscription to be renewed", func() bool { return hub.count() >= 2 })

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
	internal.WaitFor(t, "the renewal to be verified", func() bool {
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

	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithRenewAt(0.1))
	t.Cleanup(func() { sub.Close() })

	ctx := internal.TestContext(t)
	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	// The first renewal is refused, so the subscription stays active on its
	// existing lease and another attempt follows.
	internal.WaitFor(t, "the renewal to be retried after a failure", func() bool { return hub.count() >= 3 })

	for _, s := range sub.Subscriptions() {
		if s.Callback == active.Callback && s.State == websub.StateDenied {
			t.Error("a failed renewal marked the subscription denied, want it left active")
		}
	}
}

func TestWithoutAutoRenew(t *testing.T) {
	t.Parallel()

	hub := newRenewingHub(t)
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithoutAutoRenew())
	t.Cleanup(func() { sub.Close() })

	ctx := internal.TestContext(t)
	if _, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL())); err != nil {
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

	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithRenewAt(0.5))
	t.Cleanup(func() { sub.Close() })

	ctx := internal.TestContext(t)
	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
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
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithMode(websub.ModePuSH04), websub.WithRenewAt(0.1))
	t.Cleanup(func() { sub.Close() })

	ctx := internal.TestContext(t)
	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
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
