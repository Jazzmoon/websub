package tests

import (
	"context"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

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

			ctx := testContext(t)
			hub := newScriptedHub(t, "1", 1)
			sub, _ := newTestSubscriber(t, nil, opts...)
			t.Cleanup(func() { sub.Close() })
			if _, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL)); err != nil {
				t.Fatalf("subscribe: %v", err)
			}

			want := websub.StatePending
			if opts == nil {
				want = websub.StateExpired
			}
			waitFor(t, "the lease to lapse", func() bool { return stateOf(sub) == want })
			if opts != nil {
				before := hub.count("subscribe")
				waitFor(t, "further attempts", func() bool { return hub.count("subscribe") > before })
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

			ctx := testContext(t)
			hub := newScriptedHub(t, "4", 1)
			// Renewal falls due at 1s and the limit holds it until 2s.
			sub, _ := newTestSubscriber(t, nil, websub.WithRateLimit(0.5), websub.WithRenewAt(0.25))
			t.Cleanup(func() { sub.Close() })
			active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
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

	ctx := testContext(t)
	hub := newScriptedHub(t, "4", 1)
	sub, _ := newTestSubscriber(t, nil, websub.WithRenewAt(0.25))
	t.Cleanup(func() { sub.Close() })
	active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	waitFor(t, "a renewal", func() bool { return hub.count("subscribe") == 2 })
	done := make(chan error, 1)
	go func() {
		_, err := sub.Await(ctx, active)
		done <- err
	}()
	waitFor(t, "the renewal to be sent again", func() bool { return hub.count("subscribe") == 3 })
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

// An unsubscribe cut off by a restart is sent again, and the subscription it
// was ending takes no more content.
func TestInterruptedUnsubscribeIsSentAgain(t *testing.T) {
	t.Parallel()

	for _, verified := range []int{0, 1} {
		name := "never verified"
		if verified == 1 {
			name = "active"
		}
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			ctx := testContext(t)
			hub := newScriptedHub(t, "3600", verified)
			callback, current := restartableServer(t)
			store := websub.NewMemoryStore()

			first := newStoredSubscriber(t, callback, store, current)
			sub, err := first.Subscribe(ctx, "https://example.com/feed", websub.WithHub(hub.URL))
			if err != nil {
				t.Fatalf("Subscribe: %v", err)
			}
			if verified == 1 {
				if sub, err = first.Await(ctx, sub); err != nil {
					t.Fatalf("Await: %v", err)
				}
			}
			if err := first.Unsubscribe(ctx, sub); err != nil {
				t.Fatalf("Unsubscribe: %v", err)
			}
			first.Close()

			second := newStoredSubscriber(t, callback, store, current)
			waitFor(t, "the unsubscribe to be sent again", func() bool { return hub.count("unsubscribe") >= 2 })
			resp, err := http.Post(sub.Callback, "text/plain", strings.NewReader("late"))
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusNotFound {
				t.Errorf("delivery while unsubscribing = %d, want 404", resp.StatusCode)
			}
			if code := verifyIntent(t, *sub, "unsubscribe"); code != http.StatusOK {
				t.Fatalf("unsubscribe verification = %d, want 200", code)
			}
			if _, err := second.Await(ctx, sub); err != nil {
				t.Fatalf("Await: %v", err)
			}
			if n, err := store.Topics(ctx); err != nil || len(n) != 0 {
				t.Errorf("store still holds %v (%v)", n, err)
			}
		})
	}
}

// A request abandoned while waiting for its turn must not use one up.
func TestCancelledRequestsDoNotConsumeRateLimit(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	hub := newScriptedHub(t, "3600", 0)
	sub, _ := newTestSubscriber(t, nil, websub.WithRateLimit(1))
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
