package e2e

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// These do not depend on which store is behind them, so they run on memory.
func mem(t *testing.T, opts ...websub.HubOption) *env {
	t.Parallel()
	return newEnv(t, backends[0], opts...)
}

// recorder passes requests on, keeping the headers of each delivery.
type recorder struct {
	next http.Handler
	mu   sync.Mutex
	seen []http.Header
}

func (r *recorder) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	if req.Method == http.MethodPost {
		r.mu.Lock()
		r.seen = append(r.seen, req.Header.Clone())
		r.mu.Unlock()
	}
	r.next.ServeHTTP(w, req)
}

func TestDiscoveryFromDocuments(t *testing.T) {
	documents := map[string]struct{ contentType, body string }{
		"html": {"text/html", `<html><head><link rel="hub" href="HUB"><link rel="self" href="SELF"></head></html>`},
		"atom": {"application/atom+xml", `<feed xmlns="http://www.w3.org/2005/Atom"><link rel="hub" href="HUB"/><link rel="self" href="SELF"/></feed>`},
		"rss":  {"application/rss+xml", `<rss xmlns:atom="http://www.w3.org/2005/Atom"><channel><atom:link rel="hub" href="HUB"/><atom:link rel="self" href="SELF"/></channel></rss>`},
	}
	for kind, doc := range documents {
		t.Run(kind, func(t *testing.T) {
			e := mem(t)
			var url string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", doc.contentType)
				io.WriteString(w, strings.NewReplacer("HUB", e.hubAt.URL, "SELF", url).Replace(doc.body))
			}))
			t.Cleanup(server.Close)
			url = server.URL + "/doc"

			sub := e.subscriber(t)
			pending, err := sub.Subscribe(ctx(t), url)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := sub.Await(ctx(t), pending); err != nil {
				t.Fatal(err)
			}
			eventually(t, "the hub to store it", func() bool {
				subs, err := e.hub.Subscriptions(ctx(t), url)
				return err == nil && len(subs) == 1
			})
			// An empty body makes the hub fetch the document itself.
			if err := e.hub.Publish(ctx(t), url, "", nil); err != nil {
				t.Fatal(err)
			}
			eventually(t, "delivery", func() bool {
				e.box.mu.Lock()
				defer e.box.mu.Unlock()
				return len(e.box.items) == 1
			})
		})
	}
}

func TestSignatureAlgorithms(t *testing.T) {
	for _, alg := range []websub.SignatureAlgorithm{websub.SHA1, websub.SHA256, websub.SHA384, websub.SHA512} {
		t.Run(string(alg), func(t *testing.T) {
			e := mem(t, websub.WithSignatureAlgorithm(alg))
			sub := e.subscriber(t)
			rec := &recorder{next: sub}
			e.subAt.serve(rec)
			subscribe(t, sub, e.hub, e.feed)
			e.feed.publish(t, "signed")
			deliveredOnce(t, e.box, "signed")
			rec.mu.Lock()
			defer rec.mu.Unlock()
			if got := rec.seen[0].Get(websub.SignatureHeader); !strings.HasPrefix(got, string(alg)+"=") {
				t.Errorf("signature = %q", got)
			}
			if links := rec.seen[0].Values("Link"); len(links) != 2 {
				t.Errorf("Link headers = %q, want hub and self", links)
			}
		})
	}
}

func TestForgedDeliveriesNeverReachTheHandler(t *testing.T) {
	e := mem(t)
	active := subscribe(t, e.subscriber(t), e.hub, e.feed)
	wrong, err := websub.Sign(websub.SHA256, "not the secret", []byte("forged"))
	if err != nil {
		t.Fatal(err)
	}
	for _, signature := range []string{"", wrong, "nonsense", "sha256=zz"} {
		req, _ := http.NewRequest(http.MethodPost, active.Callback, strings.NewReader("forged"))
		if signature != "" {
			req.Header.Set(websub.SignatureHeader, signature)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
	}
	if n := e.box.count("forged"); n != 0 {
		t.Errorf("forged content reached the handler %d times", n)
	}
}

func TestBodySizeCap(t *testing.T) {
	e := mem(t)
	sub := e.subscriber(t, websub.WithMaxBodySize(16))
	subscribe(t, sub, e.hub, e.feed)
	big := bytes.Repeat([]byte("x"), 17)
	err := e.hub.Publish(ctx(t), e.feed.url, "text/plain", big)
	if err == nil || !strings.Contains(err.Error(), "413") {
		t.Errorf("Publish = %v, want the subscriber's 413", err)
	}
	if n := e.box.count(string(big)); n != 0 {
		t.Errorf("oversized content delivered %d times", n)
	}
}

func TestHubClampsRequestedLease(t *testing.T) {
	e := mem(t, websub.WithLeaseBounds(time.Hour, 2*time.Hour))
	sub := e.subscriber(t)
	if got := subscribe(t, sub, e.hub, e.feed, websub.WithLease(time.Minute)).Lease; got != time.Hour {
		t.Errorf("short request granted %v, want 1h", got)
	}
	if got := subscribe(t, sub, e.hub, e.feed, websub.WithLease(100*time.Hour)).Lease; got != 2*time.Hour {
		t.Errorf("long request granted %v, want 2h", got)
	}
}

func TestHooksSniffersAndTopics(t *testing.T) {
	var subscribed, unsubscribed, published, failed atomic.Int32
	e := mem(t, websub.WithHooks(websub.Hooks{
		OnSubscribe:       func(websub.HubSubscription) { subscribed.Add(1) },
		OnUnsubscribe:     func(websub.HubSubscription) { unsubscribed.Add(1) },
		OnPublish:         func(string) { published.Add(1) },
		OnDeliveryFailure: func(websub.HubSubscription, error) { failed.Add(1) },
	}))
	var sniffed atomic.Int32
	e.hub.AddSniffer("", func(string, string, []byte) { sniffed.Add(1) })
	e.hub.AddSniffer(e.feed.url, func(string, string, []byte) { sniffed.Add(1) })

	sub := e.subscriber(t)
	active := subscribe(t, sub, e.hub, e.feed)
	topics, err := e.hub.Topics(ctx(t))
	if err != nil || !slices.Equal(topics, []string{e.feed.url}) {
		t.Errorf("Topics = %v, %v", topics, err)
	}
	e.subAt.down.Store(true)
	if err := e.hub.Publish(ctx(t), e.feed.url, "text/plain", []byte("lost")); err == nil {
		t.Error("Publish succeeded to a subscriber that is down")
	}
	e.subAt.down.Store(false)
	if err := sub.Unsubscribe(ctx(t), active); err != nil {
		t.Fatal(err)
	}
	eventually(t, "the unsubscribe hook", func() bool { return unsubscribed.Load() == 1 })
	if subscribed.Load() != 1 || published.Load() != 1 || failed.Load() != 5 || sniffed.Load() != 2 {
		t.Errorf("subscribe %d, publish %d, failures %d, sniffed %d",
			subscribed.Load(), published.Load(), failed.Load(), sniffed.Load())
	}
}

func TestTopicsDoNotCross(t *testing.T) {
	e := mem(t)
	other := startFeed(t, e.hubAt.URL)
	box := &inbox{}
	subscribe(t, e.subscriber(t), e.hub, e.feed)
	subscribe(t, startSubscriber(t, newSwappable(t), box), e.hub, other)
	e.feed.publish(t, "for one")
	other.publish(t, "for two")
	deliveredOnce(t, e.box, "for one")
	deliveredOnce(t, box, "for two")
	if e.box.count("for two")+box.count("for one") != 0 {
		t.Error("content crossed between topics")
	}
}

func TestSkippingDiscovery(t *testing.T) {
	e := mem(t)
	sub := e.subscriber(t)
	topic := "https://example.com/never-fetched"
	pending, err := sub.Subscribe(ctx(t), "https://example.com/alias", websub.WithHub(e.hubAt.URL), websub.WithTopic(topic))
	if err != nil {
		t.Fatal(err)
	}
	active, err := sub.Await(ctx(t), pending)
	if err != nil || active.Topic != topic {
		t.Fatalf("Await = %+v, %v", active, err)
	}
}

func TestConcurrentPublishes(t *testing.T) {
	e := mem(t, websub.WithDeliveryConcurrency(2))
	for range 5 {
		subscribe(t, startSubscriber(t, newSwappable(t), e.box), e.hub, e.feed)
	}
	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := e.hub.Publish(context.Background(), e.feed.url, "text/plain", []byte("burst")); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := e.box.count("burst"); n != 100 {
		t.Errorf("delivered %d times, want 100", n)
	}
}

func TestForget(t *testing.T) {
	e := mem(t)
	sub := e.subscriber(t)
	active := subscribe(t, sub, e.hub, e.feed)
	sub.Forget(active)
	if len(sub.Subscriptions()) != 0 {
		t.Error("still listed")
	}
	if _, err := e.subStore.Get(ctx(t), active.Topic, active.Callback); !errors.Is(err, websub.ErrUnknownSubscription) {
		t.Errorf("Get = %v, want it gone", err)
	}
	if err := e.hub.Publish(ctx(t), e.feed.url, "text/plain", []byte("late")); err == nil {
		t.Error("a forgotten callback accepted content")
	}
}

func TestWithoutAutoRenewLapses(t *testing.T) {
	e := mem(t, short)
	first := e.subscriber(t, websub.WithoutAutoRenew())
	subscribe(t, first, e.hub, e.feed)
	time.Sleep(3 * time.Second)
	e.feed.publish(t, "too late")
	time.Sleep(500 * time.Millisecond)
	if n := e.box.count("too late"); n != 0 {
		t.Errorf("delivered %d times after the lease ended", n)
	}
	first.Close()
	subs := e.subscriber(t, websub.WithoutAutoRenew()).Subscriptions()
	if len(subs) != 1 || subs[0].State != websub.StateExpired {
		t.Errorf("after restart = %+v, want one expired", subs)
	}
}

// The hub cannot reach the subscriber to verify, and the process then
// restarts. The unsubscribe has to be finished by the next run.
func TestInterruptedUnsubscribeIsFinished(t *testing.T) {
	e := mem(t)
	first := e.subscriber(t)
	active := subscribe(t, first, e.hub, e.feed)
	e.subAt.down.Store(true)
	if err := first.Unsubscribe(ctx(t), active); err != nil {
		t.Fatal(err)
	}
	time.Sleep(300 * time.Millisecond)
	first.Close()
	if !atHub(t, e.hub, e.feed, active.Callback) {
		t.Fatal("the hub dropped it without verification")
	}
	e.subAt.down.Store(false)
	e.subscriber(t)
	eventually(t, "the hub to drop it", func() bool { return !atHub(t, e.hub, e.feed, active.Callback) })
}

func TestFailedUnsubscribeStaysSubscribed(t *testing.T) {
	e := mem(t, short)
	sub := e.subscriber(t, websub.WithRenewAt(0.5))
	active := subscribe(t, sub, e.hub, e.feed)
	e.hubAt.down.Store(true)
	if err := sub.Unsubscribe(ctx(t), active); err == nil {
		t.Fatal("Unsubscribe succeeded with the hub down")
	}
	e.hubAt.down.Store(false)
	time.Sleep(4 * time.Second)
	e.feed.publish(t, "still here")
	deliveredOnce(t, e.box, "still here")
}

func TestUserAgent(t *testing.T) {
	e := mem(t, websub.WithUserAgent("my-hub"))
	sub := e.subscriber(t)
	rec := &recorder{next: sub}
	e.subAt.serve(rec)
	subscribe(t, sub, e.hub, e.feed)
	e.feed.publish(t, "hi")
	deliveredOnce(t, e.box, "hi")
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if got := rec.seen[0].Get("User-Agent"); got != "my-hub" {
		t.Errorf("User-Agent = %q", got)
	}
}
