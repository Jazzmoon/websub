package e2e

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

const secret = "a shared secret"

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	t.Cleanup(cancel)
	return c
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(10 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

// swappable keeps one URL while the thing behind it is restarted or broken.
type swappable struct {
	*httptest.Server
	handler atomic.Pointer[http.Handler]
	down    atomic.Bool
}

func newSwappable(t *testing.T) *swappable {
	t.Helper()
	s := &swappable{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		h := s.handler.Load()
		if s.down.Load() || h == nil {
			http.Error(w, "down", http.StatusServiceUnavailable)
			return
		}
		(*h).ServeHTTP(w, r)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *swappable) serve(h http.Handler) { s.handler.Store(&h) }

func startHub(t *testing.T, at *swappable, store websub.SubscriptionStore, opts ...websub.HubOption) *websub.Hub {
	t.Helper()
	opts = append([]websub.HubOption{
		websub.WithStore(store),
		websub.WithDeliveryRetry(5, 50*time.Millisecond),
	}, opts...)
	hub, err := websub.NewHub(at.URL, opts...)
	if err != nil {
		t.Fatal(err)
	}
	at.serve(hub)
	t.Cleanup(func() {
		c, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := hub.Shutdown(c); err != nil {
			t.Errorf("hub shutdown: %v", err)
		}
	})
	return hub
}

// inbox is what one subscriber has received.
type inbox struct {
	mu    sync.Mutex
	items []string
	types []string
}

func (i *inbox) count(body string) (n int) {
	i.mu.Lock()
	defer i.mu.Unlock()
	for _, item := range i.items {
		if item == body {
			n++
		}
	}
	return n
}

func startSubscriber(t *testing.T, at *swappable, box *inbox, opts ...websub.SubscriberOption) *websub.Subscriber {
	t.Helper()
	sub, err := websub.NewSubscriber(at.URL+"/cb/", opts...)
	if err != nil {
		t.Fatal(err)
	}
	sub.OnNotify(func(_ *websub.Subscription, contentType string, body []byte) {
		box.mu.Lock()
		defer box.mu.Unlock()
		box.items = append(box.items, string(body))
		box.types = append(box.types, contentType)
	})
	at.serve(sub)
	t.Cleanup(func() { sub.Close() })
	return sub
}

// feed is a publisher's topic.
type feed struct {
	url       string
	body      atomic.Value
	publisher *websub.Publisher
}

func startFeed(t *testing.T, hubURL string) *feed {
	t.Helper()
	f := &feed{}
	f.body.Store("first")
	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)
	publisher, err := websub.NewPublisher(server.URL, websub.WithHubs(hubURL))
	if err != nil {
		t.Fatal(err)
	}
	f.url, f.publisher = server.URL+"/feed", publisher
	mux.Handle("/feed", publisher.Middleware(f.url, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain")
		io.WriteString(w, f.body.Load().(string))
	})))
	return f
}

// publish changes the feed and tells the hub.
func (f *feed) publish(t *testing.T, body string) {
	t.Helper()
	f.body.Store(body)
	if err := f.publisher.Publish(ctx(t), f.url, "", nil); err != nil {
		t.Fatalf("publish: %v", err)
	}
}

// subscribe subscribes by discovery and waits for the hub to have stored it.
func subscribe(t *testing.T, sub *websub.Subscriber, hub *websub.Hub, f *feed, opts ...websub.SubscribeOption) *websub.Subscription {
	t.Helper()
	pending, err := sub.Subscribe(ctx(t), f.url, append([]websub.SubscribeOption{websub.WithSecret(secret)}, opts...)...)
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	active, err := sub.Await(ctx(t), pending)
	if err != nil {
		t.Fatalf("await: %v", err)
	}
	eventually(t, "the hub to store the subscription", func() bool { return atHub(t, hub, f, active.Callback) })
	return active
}

// atHub reports whether the hub holds a live subscription for callback. A
// lapsed record stays in the store until its topic next publishes, so it does
// not count.
//
// A subscriber calls itself active as soon as it answers the challenge, which
// is before the hub has saved anything. Wait on this before publishing.
func atHub(t *testing.T, hub *websub.Hub, f *feed, callback string) bool {
	t.Helper()
	subs, err := hub.Subscriptions(ctx(t), f.url)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range subs {
		if s.Callback == callback && !s.Expired(time.Now()) {
			return true
		}
	}
	return false
}

// deliveredOnce waits for body, then checks no second copy follows.
func deliveredOnce(t *testing.T, box *inbox, body string) {
	t.Helper()
	eventually(t, "delivery of "+body, func() bool { return box.count(body) > 0 })
	time.Sleep(200 * time.Millisecond)
	if n := box.count(body); n != 1 {
		t.Errorf("%q delivered %d times, want once", body, n)
	}
}
