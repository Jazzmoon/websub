package tests

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// Hub behavior that is this package's own API rather than spec conformance:
// construction, validators, sniffers, hooks, retry policy, and the three
// roles wired together. The protocol cases live in tests/conformance.

// newTestServerHub returns a Hub mounted on its own server, told its own
// URL, with retries off so failures surface immediately.
func newTestServerHub(t *testing.T, opts ...websub.HubOption) *websub.Hub {
	t.Helper()

	// The hub has to be told its own URL, so the listener is opened first
	// and the handler attached before the server starts serving.
	server := httptest.NewUnstartedServer(nil)
	t.Cleanup(server.Close)

	opts = append([]websub.HubOption{websub.WithDeliveryRetry(1, 0)}, opts...)
	hub, err := websub.NewHub("http://"+server.Listener.Addr().String(), opts...)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	server.Config.Handler = hub
	server.Start()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := hub.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	return hub
}

func TestNewHubValidation(t *testing.T) {
	t.Parallel()

	if _, err := websub.NewHub("/hub"); err == nil {
		t.Error("a relative hub URL was accepted")
	}
	if _, err := websub.NewHub("https://example.com/hub", websub.WithSignatureAlgorithm("md5")); err == nil {
		t.Error("an unsupported signature algorithm was accepted")
	}
	if _, err := websub.NewHub("https://example.com/hub", websub.WithLeaseBounds(time.Hour, time.Minute)); err == nil {
		t.Error("inverted lease bounds were accepted")
	}
}

// TestEndToEnd runs a real subscriber, a real publisher, and a real hub, all
// from this package, over real HTTP.
func TestEndToEnd(t *testing.T) {
	t.Parallel()

	hub := newTestServerHub(t)

	mux := http.NewServeMux()
	content := httptest.NewServer(mux)
	t.Cleanup(content.Close)

	pub, err := websub.NewPublisher(content.URL, websub.WithHubs(hub.URL()))
	if err != nil {
		t.Fatal(err)
	}

	var feedMu sync.Mutex
	feed := "<feed>first</feed>"
	mux.Handle("/feed", pub.Middleware("/feed", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		feedMu.Lock()
		defer feedMu.Unlock()
		w.Header().Set("Content-Type", "application/atom+xml")
		w.Write([]byte(feed))
	})))

	notified := make(chan notification, 1)
	sub, _ := newTestSubscriber(t, func(s *websub.Subscription, contentType string, body []byte) {
		notified <- notification{s.Topic, contentType, string(body)}
	})

	ctx := testContext(t)
	active, err := subscribeAndAwait(ctx, sub, content.URL+"/feed", websub.WithSecret("shared-secret"))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if active.Hub != hub.URL() {
		t.Errorf("hub = %q, want %q", active.Hub, hub.URL())
	}

	// The subscriber settles as soon as it answers the challenge, a moment
	// before the hub has finished storing the subscription.
	if err := hub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	topics, err := hub.Topics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(topics) != 1 || topics[0] != content.URL+"/feed" {
		t.Fatalf("hub topics = %v", topics)
	}

	// The publisher updates the feed and pings the hub, which fetches the
	// new content and signs it out to the subscriber.
	feedMu.Lock()
	feed = "<feed>second</feed>"
	feedMu.Unlock()

	if err := pub.Publish(ctx, "/feed", "", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	select {
	case n := <-notified:
		if n.body != "<feed>second</feed>" {
			t.Errorf("body = %q, want the updated feed", n.body)
		}
		if n.contentType != "application/atom+xml" {
			t.Errorf("content type = %q, want the topic's own type", n.contentType)
		}
		if n.topic != content.URL+"/feed" {
			t.Errorf("topic = %q", n.topic)
		}
	case <-ctx.Done():
		t.Fatal("timed out waiting for the notification")
	}

	// And unsubscribing takes the subscription back off the hub.
	if err := sub.Unsubscribe(ctx, active); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if _, err := sub.Await(ctx, active); err != nil {
		t.Fatalf("Await: %v", err)
	}
	if err := hub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	remaining, err := hub.Subscriptions(ctx, content.URL+"/feed")
	if err != nil {
		t.Fatal(err)
	}
	if len(remaining) != 0 {
		t.Errorf("the hub still holds %d subscriptions", len(remaining))
	}
}

func TestHubValidatorDeniesEndToEnd(t *testing.T) {
	t.Parallel()

	hub := newTestServerHub(t)
	hub.AddValidator(func(sub *websub.HubSubscription) (bool, string) {
		return strings.HasPrefix(sub.Topic, "https://allowed.example.com/"),
			"this hub only serves allowed.example.com"
	})

	topic := newTestTopic(t, hub.URL())
	sub, _ := newTestSubscriber(t, nil)

	ctx := testContext(t)
	pending, err := sub.Subscribe(ctx, topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	final, err := sub.Await(ctx, pending)
	if err == nil {
		t.Fatal("Await returned nil, want a denial")
	}
	var denial *websub.DenialError
	if !errors.As(err, &denial) {
		t.Fatalf("err = %v, want a *DenialError", err)
	}
	if denial.Reason != "this hub only serves allowed.example.com" {
		t.Errorf("reason = %q", denial.Reason)
	}
	if final.State != websub.StateDenied {
		t.Errorf("state = %v, want denied", final.State)
	}
}

func TestHubValidatorsRunInOrder(t *testing.T) {
	t.Parallel()

	var mu sync.Mutex
	var order []string

	hub := newTestServerHub(t)
	hub.AddValidator(func(sub *websub.HubSubscription) (bool, string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, "first")
		return true, ""
	})
	hub.AddValidator(func(sub *websub.HubSubscription) (bool, string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, "second")
		return false, ""
	})
	hub.AddValidator(func(sub *websub.HubSubscription) (bool, string) {
		mu.Lock()
		defer mu.Unlock()
		order = append(order, "third")
		return true, ""
	})

	topic := newTestTopic(t, hub.URL())
	sub, _ := newTestSubscriber(t, nil)

	ctx := testContext(t)
	pending, err := sub.Subscribe(ctx, topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := sub.Await(ctx, pending); err == nil {
		t.Fatal("the subscription was not denied")
	}

	mu.Lock()
	defer mu.Unlock()
	// The first denial wins, so the third validator never runs.
	if len(order) != 2 || order[0] != "first" || order[1] != "second" {
		t.Errorf("validators ran %v, want first then second", order)
	}
}

func TestHubDefaultDenialReason(t *testing.T) {
	t.Parallel()

	hub := newTestServerHub(t)
	hub.AddValidator(func(sub *websub.HubSubscription) (bool, string) { return false, "" })

	topic := newTestTopic(t, hub.URL())
	sub, _ := newTestSubscriber(t, nil)

	ctx := testContext(t)
	pending, err := sub.Subscribe(ctx, topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	_, err = sub.Await(ctx, pending)

	var denial *websub.DenialError
	if !errors.As(err, &denial) {
		t.Fatalf("err = %v, want a *DenialError", err)
	}
	// A validator that gives no reason still produces something the
	// subscriber can log.
	if denial.Reason == "" {
		t.Error("the denial carries no reason at all")
	}
}

func TestHubSniffer(t *testing.T) {
	t.Parallel()

	hub := newTestServerHub(t)

	type sniffed struct{ topic, contentType, body string }
	all := make(chan sniffed, 4)
	specific := make(chan sniffed, 4)

	hub.AddSniffer("", func(topic, contentType string, body []byte) {
		all <- sniffed{topic, contentType, string(body)}
	})
	hub.AddSniffer("https://example.com/wanted", func(topic, contentType string, body []byte) {
		specific <- sniffed{topic, contentType, string(body)}
	})

	ctx := testContext(t)
	if err := hub.Publish(ctx, "https://example.com/wanted", "text/plain", []byte("watched")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := hub.Publish(ctx, "https://example.com/other", "text/plain", []byte("ignored")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	if got := <-specific; got.body != "watched" {
		t.Errorf("the topic sniffer saw %q", got.body)
	}
	select {
	case got := <-specific:
		t.Errorf("the topic sniffer saw content for another topic: %q", got.topic)
	default:
	}
	if len(all) != 2 {
		t.Errorf("the catch all sniffer saw %d publishes, want 2", len(all))
	}
}

func TestHubRetriesDelivery(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	hub := newTestServerHub(t, websub.WithStore(store), websub.WithDeliveryRetry(3, time.Millisecond))

	var mu sync.Mutex
	var attempts int
	broken := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		mu.Unlock()
		http.Error(w, "no", http.StatusInternalServerError)
	}))
	t.Cleanup(broken.Close)

	ctx := testContext(t)
	topic := "https://example.com/feed"
	err := store.Save(ctx, websub.Subscription{
		Topic:    topic,
		Callback: broken.URL + "/cb",
		State:    websub.StateActive,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := hub.Publish(ctx, topic, "text/plain", []byte("payload")); err == nil {
		t.Fatal("Publish returned nil despite delivery failing")
	}

	mu.Lock()
	defer mu.Unlock()
	if attempts != 3 {
		t.Errorf("delivery was attempted %d times, want 3", attempts)
	}
}

func TestHubStopsRetryingOnSuccess(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	hub := newTestServerHub(t, websub.WithStore(store), websub.WithDeliveryRetry(5, time.Millisecond))

	var mu sync.Mutex
	var attempts int
	flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		attempts++
		n := attempts
		mu.Unlock()

		if n < 2 {
			http.Error(w, "not yet", http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(flaky.Close)

	ctx := testContext(t)
	topic := "https://example.com/feed"
	err := store.Save(ctx, websub.Subscription{
		Topic:    topic,
		Callback: flaky.URL + "/cb",
		State:    websub.StateActive,
	})
	if err != nil {
		t.Fatal(err)
	}

	if err := hub.Publish(ctx, topic, "text/plain", []byte("payload")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if attempts != 2 {
		t.Errorf("delivery was attempted %d times, want it to stop at the first success", attempts)
	}
}

func TestHubHooks(t *testing.T) {
	t.Parallel()

	var (
		mu            sync.Mutex
		subscribed    int
		unsubscribed  int
		published     []string
		deliveryFails int
	)
	hooks := websub.Hooks{
		OnSubscribe:   func(sub websub.HubSubscription) { mu.Lock(); subscribed++; mu.Unlock() },
		OnUnsubscribe: func(sub websub.HubSubscription) { mu.Lock(); unsubscribed++; mu.Unlock() },
		OnPublish:     func(topic string) { mu.Lock(); published = append(published, topic); mu.Unlock() },
		OnDeliveryFailure: func(sub websub.HubSubscription, err error) {
			mu.Lock()
			deliveryFails++
			mu.Unlock()
		},
	}

	hub := newTestServerHub(t, websub.WithHooks(hooks))
	topic := newTestTopic(t, hub.URL())
	sub, _ := newTestSubscriber(t, nil)

	ctx := testContext(t)
	active, err := subscribeAndAwait(ctx, sub, topic.URL())
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := hub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	if err := hub.Publish(ctx, topic.URL(), "text/plain", []byte("payload")); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if err := sub.Unsubscribe(ctx, active); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if _, err := sub.Await(ctx, active); err != nil {
		t.Fatal(err)
	}
	if err := hub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	mu.Lock()
	defer mu.Unlock()
	if subscribed != 1 {
		t.Errorf("OnSubscribe fired %d times, want 1", subscribed)
	}
	if unsubscribed != 1 {
		t.Errorf("OnUnsubscribe fired %d times, want 1", unsubscribed)
	}
	if len(published) != 1 || published[0] != topic.URL() {
		t.Errorf("OnPublish saw %v", published)
	}
	if deliveryFails != 0 {
		t.Errorf("OnDeliveryFailure fired %d times, want 0", deliveryFails)
	}
}

func TestHubPartialHooksDoNotPanic(t *testing.T) {
	t.Parallel()

	// Only one hook is set, so every other call site has to tolerate nil.
	var mu sync.Mutex
	var seen int
	hub := newTestServerHub(t, websub.WithHooks(websub.Hooks{
		OnPublish: func(topic string) { mu.Lock(); seen++; mu.Unlock() },
	}))

	topic := newTestTopic(t, hub.URL())
	sub, _ := newTestSubscriber(t, nil)

	ctx := testContext(t)
	if _, err := subscribeAndAwait(ctx, sub, topic.URL()); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := hub.Publish(ctx, topic.URL(), "text/plain", []byte("payload")); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if seen != 1 {
		t.Errorf("OnPublish fired %d times, want 1", seen)
	}
}

func TestHubRejectsDirectContentWithoutSelfLink(t *testing.T) {
	t.Parallel()

	hub := newTestServerHub(t)
	resp, err := http.Post(hub.URL(), "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("status = %d, want 400", resp.StatusCode)
	}
}

func TestHubPublishUnreachableTopic(t *testing.T) {
	t.Parallel()

	hub := newTestServerHub(t)
	// An empty body makes the hub fetch the topic, which does not exist.
	if err := hub.Publish(testContext(t), "http://127.0.0.1:1/feed", "", nil); err == nil {
		t.Fatal("Publish returned nil for an unreachable topic")
	}
}
