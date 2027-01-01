package subscriber_test

import (
	"context"
	"math"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

// Both a backlog after a restart and new subscriptions stay under the limit.
func TestRateLimitSpacesRequests(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	var mu sync.Mutex
	var seen []time.Time
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		seen = append(seen, time.Now())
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

	start := time.Now()
	sub := newStoredSubscriber(t, callback, store, current, websub.WithRateLimit(10))
	if took := time.Since(start); took > 100*time.Millisecond {
		t.Errorf("startup took %v, want it not to wait on the limit", took)
	}
	if _, err := sub.Subscribe(ctx, "https://example.com/new", websub.WithHub(hub.URL)); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	count := func() int {
		mu.Lock()
		defer mu.Unlock()
		return len(seen)
	}
	internal.WaitFor(t, "every request", func() bool { return count() >= 5 })

	mu.Lock()
	defer mu.Unlock()
	// Five requests at 10 a second span 400ms, less a little for timing.
	if span := seen[4].Sub(seen[0]); span < 350*time.Millisecond {
		t.Errorf("five requests arrived within %v, want at least 400ms", span)
	}
}

// A request abandoned while waiting for its turn must not use one up.
func TestCancelledRequestsDoNotConsumeRateLimit(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := newScriptedHub(t, "3600", 0)
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithRateLimit(1))
	t.Cleanup(func() { sub.Close() })
	subscribe := func(ctx context.Context) error {
		_, err := sub.Subscribe(ctx, "https://example.com/feed", websub.WithHub(hub.URL))
		return err
	}
	if err := subscribe(ctx); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	for range 5 {
		short, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		if err := subscribe(short); err == nil {
			t.Fatal("Subscribe succeeded without waiting its turn")
		}
		cancel()
	}
	start := time.Now()
	if err := subscribe(ctx); err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if waited := time.Since(start); waited > 1500*time.Millisecond {
		t.Errorf("waited %v for a turn, want about a second", waited)
	}
}

// Live subscriptions are renewed before lapsed ones are asked for again.
func TestLiveRenewalsGoFirst(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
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
	internal.WaitFor(t, "a request", func() bool {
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

func TestRateLimitIsValidated(t *testing.T) {
	t.Parallel()

	for name, rate := range map[string]float64{"negative": -1, "NaN": math.NaN()} {
		if _, err := websub.NewSubscriber("https://example.com/websub/", websub.WithRateLimit(rate)); err == nil {
			t.Errorf("a %s rate limit was accepted", name)
		}
	}
}

// A hub may give the wait as seconds or as a date.
func TestRetryAfterHoldsBackRequests(t *testing.T) {
	t.Parallel()

	for name, header := range map[string]func() string{
		"seconds": func() string { return "2" },
		"date":    func() string { return time.Now().Add(3 * time.Second).UTC().Format(http.TimeFormat) },
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := internal.TestContext(t)
			var requests atomic.Int32
			hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				if requests.Add(1) == 1 {
					w.Header().Set("Retry-After", header())
					w.WriteHeader(http.StatusTooManyRequests)
					return
				}
				w.WriteHeader(http.StatusAccepted)
			}))
			t.Cleanup(hub.Close)
			sub, _ := internal.NewTestSubscriber(t, nil)

			if _, err := sub.Subscribe(ctx, "https://example.com/a", websub.WithHub(hub.URL)); err == nil {
				t.Fatal("Subscribe succeeded against a 429")
			}
			start := time.Now()
			if _, err := sub.Subscribe(ctx, "https://example.com/b", websub.WithHub(hub.URL)); err != nil {
				t.Fatalf("Subscribe: %v", err)
			}
			if waited := time.Since(start); waited < 1500*time.Millisecond {
				t.Errorf("next request went after %v, want the wait the hub asked for", waited)
			}
		})
	}
}
