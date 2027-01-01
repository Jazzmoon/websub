package subscriber_test

import (
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

// A refused unsubscribe leaves the subscription live, so it must go on being
// renewed, or it lapses anyway.
func TestFailedUnsubscribeKeepsRenewing(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	var subscribes atomic.Int32
	hub := verifyingHub(t, &subscribes, true)
	sub, _ := internal.NewTestSubscriber(t, nil)
	t.Cleanup(func() { sub.Close() })

	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := sub.Unsubscribe(ctx, active); err == nil {
		t.Fatal("Unsubscribe succeeded against a failing hub")
	}
	before := subscribes.Load()
	internal.WaitFor(t, "another renewal", func() bool { return subscribes.Load() >= before+2 })
}

// The same for a request still awaiting verification: it has to be retried.
func TestFailedUnsubscribeKeepsPendingRequest(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	var subscribes atomic.Int32
	hub := verifyingHub(t, &subscribes, false)
	sub, _ := internal.NewTestSubscriber(t, nil)
	t.Cleanup(func() { sub.Close() })

	pending, err := sub.Subscribe(ctx, "https://example.com/feed",
		websub.WithHub(hub.URL), websub.WithLease(time.Second))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := sub.Unsubscribe(ctx, pending); err == nil {
		t.Fatal("Unsubscribe succeeded against a failing hub")
	}
	internal.WaitFor(t, "the request to be sent again", func() bool { return subscribes.Load() >= 2 })
	if code := verifyIntent(t, *pending, "subscribe"); code != http.StatusOK {
		t.Errorf("verification = %d, want 200", code)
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

			ctx := internal.TestContext(t)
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
			internal.WaitFor(t, "the unsubscribe to be sent again", func() bool { return hub.count("unsubscribe") >= 2 })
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

// Failing to unsubscribe says nothing about the subscribe still being awaited.
func TestFailedUnsubscribeDoesNotWakeAwait(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	var subscribes atomic.Int32
	hub := verifyingHub(t, &subscribes, false)
	sub, _ := internal.NewTestSubscriber(t, nil)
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
