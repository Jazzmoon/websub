package tests

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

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

			ctx := testContext(t)
			hub := newScriptedHub(t, "1", 1)
			// The next turn comes well after the one second lease ends.
			sub, _ := newTestSubscriber(t, nil, append(opts, websub.WithRateLimit(0.4))...)
			t.Cleanup(func() { sub.Close() })
			active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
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

	ctx := testContext(t)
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
	sub, _ := newTestSubscriber(t, nil, websub.WithRenewAt(0.25))
	t.Cleanup(func() { sub.Close() })
	active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	waitFor(t, "a failed retry", func() bool { return requests.Load() >= 3 })
	time.Sleep(100 * time.Millisecond)
	if code := verifyIntent(t, *active, "subscribe"); code != http.StatusOK {
		t.Errorf("late verification = %d, want 200", code)
	}
}

// Live subscriptions are renewed before lapsed ones are asked for again.
func TestLiveRenewalsGoFirst(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var mu sync.Mutex
	var order []string
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		order = append(order, r.FormValue("hub.callback"))
		mu.Unlock()
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(hub.Close)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()
	for _, id := range []string{"a", "b", "c", "d"} {
		if err := store.Save(ctx, lapsedRecord(hub.URL, callback+id)); err != nil {
			t.Fatal(err)
		}
	}
	live := lapsedRecord(hub.URL, callback+"live")
	live.ExpiresAt = time.Now().Add(time.Minute)
	if err := store.Save(ctx, live); err != nil {
		t.Fatal(err)
	}

	newStoredSubscriber(t, callback, store, current, websub.WithRateLimit(20))
	waitFor(t, "a request", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(order) > 0
	})
	mu.Lock()
	defer mu.Unlock()
	if order[0] != live.Callback {
		t.Errorf("first request was for %s, want the live subscription", order[0])
	}
}

// Failing to unsubscribe says nothing about the subscribe still being awaited.
func TestFailedUnsubscribeDoesNotWakeAwait(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var subscribes atomic.Int32
	hub := verifyingHub(t, &subscribes, false)
	sub, _ := newTestSubscriber(t, nil)
	t.Cleanup(func() { sub.Close() })
	pending, err := sub.Subscribe(ctx, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	done := make(chan error, 1)
	go func() {
		_, err := sub.Await(ctx, pending)
		done <- err
	}()
	time.Sleep(100 * time.Millisecond)
	if err := sub.Unsubscribe(ctx, pending); err == nil {
		t.Fatal("Unsubscribe succeeded against a failing hub")
	}
	select {
	case err := <-done:
		t.Fatalf("Await returned early: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	verifyIntent(t, *pending, "subscribe")
	if err := <-done; err != nil {
		t.Errorf("Await: %v", err)
	}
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

// Once Close returns, the caller may close the store.
func TestCloseWaitsForStoreWork(t *testing.T) {
	t.Parallel()

	callback, current := restartableServer(t)
	store := &slowStore{SubscriptionStore: websub.NewMemoryStore()}
	ended := lapsedRecord("https://hub.example", callback+"abc")
	ended.State = websub.StateUnsubscribed
	if err := store.Save(testContext(t), ended); err != nil {
		t.Fatal(err)
	}

	sub := newStoredSubscriber(t, callback, store, current)
	waitFor(t, "a delete to start", func() bool { return store.busy.Load() > 0 })
	sub.Close()
	if n := store.busy.Load(); n != 0 {
		t.Errorf("Close returned with %d store calls under way", n)
	}
}

func TestLapsedPendingRequestWithoutAutoRenew(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	hub := newScriptedHub(t, "3600", 0)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()
	saved := lapsedRecord(hub.URL, callback+"abc")
	saved.State = websub.StatePending
	if err := store.Save(ctx, saved); err != nil {
		t.Fatal(err)
	}

	sub := newStoredSubscriber(t, callback, store, current, websub.WithoutAutoRenew())
	time.Sleep(200 * time.Millisecond)
	if n := hub.count("subscribe"); n != 0 || stateOf(sub) != websub.StateExpired {
		t.Errorf("requests = %d, state = %v; want none and expired", n, stateOf(sub))
	}
}

func TestRetryAfterDate(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var requests atomic.Int32
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Retry-After", time.Now().Add(3*time.Second).UTC().Format(http.TimeFormat))
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(hub.Close)
	sub, _ := newTestSubscriber(t, nil)

	if _, err := sub.Subscribe(ctx, "https://example.com/a", websub.WithHub(hub.URL)); err == nil {
		t.Fatal("Subscribe succeeded against a 429")
	}
	start := time.Now()
	if _, err := sub.Subscribe(ctx, "https://example.com/b", websub.WithHub(hub.URL)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if waited := time.Since(start); waited < 1500*time.Millisecond {
		t.Errorf("next request went after %v, want the date the hub gave", waited)
	}
}

func TestRateLimitRejectsNaN(t *testing.T) {
	t.Parallel()

	callback := "https://example.com/websub/"
	if _, err := websub.NewSubscriber(callback, websub.WithRateLimit(math.NaN())); err == nil {
		t.Error("a NaN rate limit was accepted")
	}
}
