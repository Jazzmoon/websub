package subscriber_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

func TestSubscribeReturnsBeforeVerification(t *testing.T) {
	t.Parallel()

	hub := internal.NewTestHub(t)
	hub.HoldVerification = true
	topic := internal.NewTestTopic(t, hub.URL())
	sub, _ := internal.NewTestSubscriber(t, nil)

	pending, err := sub.Subscribe(internal.TestContext(t), topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if pending.State != websub.StatePending {
		t.Errorf("state = %v, want pending", pending.State)
	}
}

func TestSubscribeWithKnownHubSkipsDiscovery(t *testing.T) {
	t.Parallel()

	hub := internal.NewTestHub(t)
	sub, _ := internal.NewTestSubscriber(t, nil)

	// No topic server exists, so this can only succeed if discovery is
	// skipped entirely.
	ctx := internal.TestContext(t)
	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if active.Topic != "https://example.com/feed" {
		t.Errorf("topic = %q", active.Topic)
	}
	if active.Hub != hub.URL() {
		t.Errorf("hub = %q, want %q", active.Hub, hub.URL())
	}
}

func TestSubscribeWithExplicitTopic(t *testing.T) {
	t.Parallel()

	hub := internal.NewTestHub(t)
	sub, _ := internal.NewTestSubscriber(t, nil)

	ctx := internal.TestContext(t)
	active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/alias",
		websub.WithHub(hub.URL()), websub.WithTopic("https://example.com/canonical"))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if active.Topic != "https://example.com/canonical" {
		t.Errorf("topic = %q, want the explicit one", active.Topic)
	}
}

func TestUnsubscribeUnknownSubscription(t *testing.T) {
	t.Parallel()

	sub, callback := internal.NewTestSubscriber(t, nil)
	err := sub.Unsubscribe(internal.TestContext(t), &websub.Subscription{Callback: callback + "nope"})
	if !errors.Is(err, websub.ErrUnknownSubscription) {
		t.Fatalf("err = %v, want ErrUnknownSubscription", err)
	}
}

func TestAwaitUnknownSubscription(t *testing.T) {
	t.Parallel()

	sub, callback := internal.NewTestSubscriber(t, nil)
	_, err := sub.Await(internal.TestContext(t), &websub.Subscription{Callback: callback + "nope"})
	if !errors.Is(err, websub.ErrUnknownSubscription) {
		t.Fatalf("err = %v, want ErrUnknownSubscription", err)
	}
}

func TestSubscribeHubRejects(t *testing.T) {
	t.Parallel()

	hub := internal.NewTestHub(t)
	hub.Reject = http.StatusForbidden
	topic := internal.NewTestTopic(t, hub.URL())
	sub, _ := internal.NewTestSubscriber(t, nil)

	_, err := sub.Subscribe(internal.TestContext(t), topic.URL())
	if !errors.Is(err, websub.ErrSubscriptionDenied) {
		t.Fatalf("err = %v, want ErrSubscriptionDenied", err)
	}
	// A request the hub refused outright leaves nothing behind.
	if got := len(sub.Subscriptions()); got != 0 {
		t.Errorf("Subscriptions() has %d entries, want 0", got)
	}
}

func TestSubscribeDiscoveryFailure(t *testing.T) {
	t.Parallel()

	// A topic that advertises no hub cannot be subscribed to.
	topic := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("no links here"))
	}))
	t.Cleanup(topic.Close)

	sub, _ := internal.NewTestSubscriber(t, nil)
	_, err := sub.Subscribe(internal.TestContext(t), topic.URL)
	if !errors.Is(err, websub.ErrDiscoveryFailed) {
		t.Fatalf("err = %v, want ErrDiscoveryFailed", err)
	}
}

func TestNewSubscriberRejectsRelativeCallback(t *testing.T) {
	t.Parallel()

	for _, callback := range []string{"/websub/", "websub", ""} {
		if _, err := websub.NewSubscriber(callback); err == nil {
			t.Errorf("NewSubscriber(%q) succeeded, want an error", callback)
		}
	}
}

func TestSubscriptionsAndForget(t *testing.T) {
	t.Parallel()

	hub := internal.NewTestHub(t)
	topic := internal.NewTestTopic(t, hub.URL())
	sub, _ := internal.NewTestSubscriber(t, nil)

	ctx := internal.TestContext(t)
	active, err := internal.SubscribeAndAwait(ctx, sub, topic.URL())
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if got := len(sub.Subscriptions()); got != 1 {
		t.Fatalf("Subscriptions() has %d entries, want 1", got)
	}

	sub.Forget(active)
	if got := len(sub.Subscriptions()); got != 0 {
		t.Errorf("Subscriptions() has %d entries after Forget, want 0", got)
	}
}
