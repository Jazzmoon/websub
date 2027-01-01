package subscriber_test

import (
	"errors"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

// A hub may revoke a subscription it has already verified by sending
// hub.mode=denied to the callback.
//
// https://www.w3.org/TR/websub/#subscription-validation
func TestDenialRevokesActiveSubscription(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := internal.NewTestHub(t)
	topic := internal.NewTestTopic(t, hub.URL())

	var delivered atomic.Int32
	sub, _ := internal.NewTestSubscriber(t, func(*websub.Subscription, string, []byte) { delivered.Add(1) })
	t.Cleanup(func() { sub.Close() })

	active, err := internal.SubscribeAndAwait(ctx, sub, topic.URL())
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	q := url.Values{
		"hub.mode":   {"denied"},
		"hub.topic":  {active.Topic},
		"hub.reason": {"revoked"},
	}
	resp, err := http.Get(active.Callback + "?" + q.Encode())
	if err != nil {
		t.Fatalf("denial: %v", err)
	}
	resp.Body.Close()

	subs := sub.Subscriptions()
	if len(subs) != 1 {
		t.Fatalf("got %d subscriptions, want 1", len(subs))
	}
	if subs[0].State != websub.StateDenied {
		t.Errorf("state after denial = %v, want denied", subs[0].State)
	}

	// Await reports the revocation the same way it reports an initial denial.
	if _, err := sub.Await(ctx, active); !errors.Is(err, websub.ErrSubscriptionDenied) {
		t.Errorf("Await after denial = %v, want ErrSubscriptionDenied", err)
	}

	resp, err = http.Post(active.Callback, "text/plain", strings.NewReader("after revocation"))
	if err != nil {
		t.Fatalf("delivery: %v", err)
	}
	resp.Body.Close()
	if n := delivered.Load(); n != 0 {
		t.Errorf("handler ran %d times for a revoked subscription, want 0", n)
	}
}

// Renewing a revoked subscription would ask the hub for it straight back.
func TestDenialStopsRenewal(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := newRenewingHub(t)
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithRenewAt(0.5))
	t.Cleanup(func() { sub.Close() })

	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}

	q := url.Values{"hub.mode": {"denied"}, "hub.topic": {active.Topic}}
	resp, err := http.Get(active.Callback + "?" + q.Encode())
	if err != nil {
		t.Fatalf("denial: %v", err)
	}
	resp.Body.Close()

	before := hub.count()
	time.Sleep(2 * active.Lease)
	if after := hub.count(); after != before {
		t.Errorf("subscriber sent %d more requests after being denied", after-before)
	}
}
