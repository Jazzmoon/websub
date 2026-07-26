// Package tests is the black box test suite for websubtest. Every case here
// is written the way a consumer of this module would write one, which is the
// point: if these are awkward, the module is awkward.
package tests

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/websubtest"
)

// mySubscriber stands in for the code a consumer would be testing.
type mySubscriber struct {
	subscriber *websub.Subscriber
	received   chan string
}

func newMySubscriber(t *testing.T, opts ...websub.SubscriberOption) *mySubscriber {
	t.Helper()

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	s := &mySubscriber{received: make(chan string, 4)}
	sub, err := websub.NewSubscriber(server.URL+"/websub/", opts...)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	sub.OnNotify(func(_ *websub.Subscription, _ string, body []byte) {
		s.received <- string(body)
	})

	s.subscriber = sub
	mux.Handle("/websub/", sub)
	return s
}

func (s *mySubscriber) expect(t *testing.T) string {
	t.Helper()
	select {
	case body := <-s.received:
		return body
	case <-time.After(30 * time.Second):
		t.Fatal("nothing was delivered")
		return ""
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// TestSubscriberAgainstFakeHub is the case the websubtest module exists for:
// a consumer testing their own subscriber end to end, without a network.
func TestSubscriberAgainstFakeHub(t *testing.T) {
	t.Parallel()

	hub := websubtest.NewHub(t)
	topic := websubtest.NewPublisher(t, hub, "application/atom+xml", "<feed>first</feed>")
	me := newMySubscriber(t)

	ctx := testContext(t)
	pending, err := me.subscriber.Subscribe(ctx, topic.URL(), websub.WithSecret("s3cret"))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	active, err := me.subscriber.Await(ctx, pending)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if active.State != websub.StateActive {
		t.Fatalf("state = %v, want active", active.State)
	}
	if active.Hub != hub.URL() {
		t.Errorf("hub = %q, want the fake hub at %q", active.Hub, hub.URL())
	}

	// Discovery had to happen for the subscriber to find the hub at all.
	if topic.Requests() == 0 {
		t.Error("the topic was never fetched, so no discovery took place")
	}

	if got := hub.Subscriptions(t, topic.URL()); len(got) != 1 {
		t.Fatalf("the hub holds %d subscriptions, want 1", len(got))
	}

	topic.SetContent("application/atom+xml", "<feed>second</feed>")
	topic.Publish(t)

	if body := me.expect(t); body != "<feed>second</feed>" {
		t.Errorf("delivered %q, want the updated feed", body)
	}
}

func TestFakeHubDistributesExplicitContent(t *testing.T) {
	t.Parallel()

	hub := websubtest.NewHub(t)
	topic := websubtest.NewPublisher(t, hub, "text/plain", "ignored")
	me := newMySubscriber(t)

	ctx := testContext(t)
	pending, err := me.subscriber.Subscribe(ctx, topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if _, err := me.subscriber.Await(ctx, pending); err != nil {
		t.Fatalf("Await: %v", err)
	}
	hub.Settle(t)

	// Content given to Publish is distributed as is, without the hub
	// fetching the topic.
	hub.Publish(t, topic.URL(), websubtest.Content{Type: "application/json", Body: `{"direct":true}`})

	if body := me.expect(t); body != `{"direct":true}` {
		t.Errorf("delivered %q", body)
	}
}

func TestFakeHubDenies(t *testing.T) {
	t.Parallel()

	hub := websubtest.NewHub(t, websubtest.DenyAll("not on the allow list"))
	topic := websubtest.NewPublisher(t, hub, "text/plain", "content")
	me := newMySubscriber(t)

	ctx := testContext(t)
	pending, err := me.subscriber.Subscribe(ctx, topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	final, err := me.subscriber.Await(ctx, pending)
	if err == nil {
		t.Fatal("Await returned nil, want a denial")
	}
	if !strings.Contains(err.Error(), "not on the allow list") {
		t.Errorf("err = %v, want the configured reason", err)
	}
	if final.State != websub.StateDenied {
		t.Errorf("state = %v, want denied", final.State)
	}
}

func TestFakeHubHonorsHubOptions(t *testing.T) {
	t.Parallel()

	hub := websubtest.NewHub(t, websubtest.WithHubOptions(
		websub.WithLeaseBounds(time.Hour, time.Hour),
	))
	topic := websubtest.NewPublisher(t, hub, "text/plain", "content")
	me := newMySubscriber(t)

	ctx := testContext(t)
	pending, err := me.subscriber.Subscribe(ctx, topic.URL(), websub.WithLease(999*time.Hour))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	active, err := me.subscriber.Await(ctx, pending)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	if active.Lease != time.Hour {
		t.Errorf("lease = %v, want the hub's bound of 1h", active.Lease)
	}
}

func TestFakeHubPuSH04Mode(t *testing.T) {
	t.Parallel()

	hub := websubtest.NewHub(t, websubtest.WithMode(websub.ModePuSH04))
	topic := websubtest.NewPublisher(t, hub, "text/plain", "content")
	me := newMySubscriber(t, websub.WithMode(websub.ModePuSH04))

	ctx := testContext(t)
	pending, err := me.subscriber.Subscribe(ctx, topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	active, err := me.subscriber.Await(ctx, pending)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}
	// Under 0.4 a subscription with no lease never expires.
	if !active.ExpiresAt.IsZero() {
		t.Errorf("ExpiresAt = %v, want zero for a permanent subscription", active.ExpiresAt)
	}
}

func TestUnsubscribeAgainstFakeHub(t *testing.T) {
	t.Parallel()

	hub := websubtest.NewHub(t)
	topic := websubtest.NewPublisher(t, hub, "text/plain", "content")
	me := newMySubscriber(t)

	ctx := testContext(t)
	pending, err := me.subscriber.Subscribe(ctx, topic.URL())
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	active, err := me.subscriber.Await(ctx, pending)
	if err != nil {
		t.Fatalf("Await: %v", err)
	}

	if err := me.subscriber.Unsubscribe(ctx, active); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	if _, err := me.subscriber.Await(ctx, active); err != nil {
		t.Fatalf("Await after Unsubscribe: %v", err)
	}
	if got := hub.Subscriptions(t, topic.URL()); len(got) != 0 {
		t.Errorf("the hub still holds %d subscriptions", len(got))
	}
}

// TestPublisherAgainstOwnHub covers the other direction: a consumer testing
// their own hub with a fake publisher pointed at it.
func TestPublisherAgainstOwnHub(t *testing.T) {
	t.Parallel()

	server := httptest.NewUnstartedServer(nil)
	t.Cleanup(server.Close)

	myHub, err := websub.NewHub("http://" + server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server.Config.Handler = myHub
	server.Start()

	sniffed := make(chan string, 1)
	myHub.AddSniffer("", func(topic, contentType string, body []byte) {
		sniffed <- string(body)
	})

	topic := websubtest.NewPublisherAt(t, myHub.URL(), "application/atom+xml", "<feed>published</feed>")
	topic.Publish(t)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := myHub.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}

	select {
	case body := <-sniffed:
		if body != "<feed>published</feed>" {
			t.Errorf("the hub saw %q", body)
		}
	default:
		t.Fatal("the hub never saw the published content")
	}
}
