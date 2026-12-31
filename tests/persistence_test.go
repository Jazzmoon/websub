package tests

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// A process that restarts keeps its callback URL, and the hub keeps delivering
// to the callbacks it verified. A subscriber given a store should still accept
// that content and know about the subscription.
func TestSubscriptionSurvivesRestart(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	hub := newTestHub(t)
	topic := newTestTopic(t, hub.URL())

	// One server whose handler can be swapped, so the callback URL stays the
	// same across the "restart".
	var current atomic.Pointer[websub.Subscriber]
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current.Load().ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)

	store := websub.NewMemoryStore()

	start := func() *websub.Subscriber {
		s, err := websub.NewSubscriber(server.URL+"/websub/", websub.WithStore(store))
		if err != nil {
			t.Fatalf("NewSubscriber: %v", err)
		}
		t.Cleanup(func() { s.Close() })
		current.Store(s)
		return s
	}

	first := start()
	if _, err := subscribeAndAwait(ctx, first, topic.URL()); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	hub.awaitSettled(t, ctx)
	first.Close()

	second := start()
	got := make(chan string, 1)
	second.OnNotify(func(_ *websub.Subscription, _ string, body []byte) { got <- string(body) })

	hub.publish(t, topic.URL(), "text/plain", "after restart")

	select {
	case body := <-got:
		if body != "after restart" {
			t.Errorf("body = %q", body)
		}
	default:
		t.Error("content delivered after the restart never reached the handler")
	}
	if n := len(second.Subscriptions()); n != 1 {
		t.Errorf("restarted subscriber knows %d subscriptions, want 1", n)
	}
}

// newStoredSubscriber starts a subscriber over store behind server, standing
// in for one run of a process.
func newStoredSubscriber(t *testing.T, callback string, store websub.SubscriptionStore, current *atomic.Pointer[websub.Subscriber], opts ...websub.SubscriberOption) *websub.Subscriber {
	t.Helper()

	s, err := websub.NewSubscriber(callback, append(opts, websub.WithStore(store))...)
	if err != nil {
		t.Fatalf("NewSubscriber: %v", err)
	}
	t.Cleanup(func() { s.Close() })
	current.Store(s)
	return s
}

// restartableServer serves whichever subscriber is current, so the callback
// URL stays the same from one run to the next.
func restartableServer(t *testing.T) (string, *atomic.Pointer[websub.Subscriber]) {
	t.Helper()

	current := new(atomic.Pointer[websub.Subscriber])
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		current.Load().ServeHTTP(w, r)
	}))
	t.Cleanup(server.Close)
	return server.URL + "/websub/", current
}

// verifyIntent plays the hub's side of a verification request.
func verifyIntent(t *testing.T, sub websub.Subscription, mode string) int {
	t.Helper()

	q := url.Values{
		"hub.mode":          {mode},
		"hub.topic":         {sub.Topic},
		"hub.challenge":     {"challenge"},
		"hub.lease_seconds": {"3600"},
	}
	resp, err := http.Get(sub.Callback + "?" + q.Encode())
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	resp.Body.Close()
	return resp.StatusCode
}

func TestPendingRequestsSurviveRestart(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	hub := newTestHub(t)
	hub.holdVerification = true
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()

	first := newStoredSubscriber(t, callback, store, current)
	pending, err := first.Subscribe(ctx, "https://example.com/feed", websub.WithHub(hub.URL()))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}

	second := newStoredSubscriber(t, callback, store, current)
	if code := verifyIntent(t, *pending, "subscribe"); code != http.StatusOK {
		t.Fatalf("subscribe verification after restart = %d, want 200", code)
	}
	active, err := second.Await(ctx, pending)
	if err != nil || active.State != websub.StateActive {
		t.Fatalf("Await = %+v, %v; want active", active, err)
	}

	if err := second.Unsubscribe(ctx, active); err != nil {
		t.Fatalf("Unsubscribe: %v", err)
	}
	third := newStoredSubscriber(t, callback, store, current)
	if code := verifyIntent(t, *active, "unsubscribe"); code != http.StatusOK {
		t.Fatalf("unsubscribe verification after restart = %d, want 200", code)
	}
	gone, err := third.Await(ctx, active)
	if err != nil || gone.State != websub.StateUnsubscribed {
		t.Fatalf("Await = %+v, %v; want unsubscribed", gone, err)
	}
	if _, err := store.Get(ctx, active.Topic, active.Callback); !errors.Is(err, websub.ErrUnknownSubscription) {
		t.Errorf("Get after unsubscribe = %v, want ErrUnknownSubscription", err)
	}
}

func TestEndedSubscriptionsLeaveTheStore(t *testing.T) {
	t.Parallel()

	for _, end := range []string{"denied", "forgotten"} {
		t.Run(end, func(t *testing.T) {
			t.Parallel()

			ctx := testContext(t)
			hub := newTestHub(t)
			store := websub.NewMemoryStore()
			sub, _ := newTestSubscriber(t, nil, websub.WithStore(store))
			t.Cleanup(func() { sub.Close() })

			active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
			if err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			hub.awaitSettled(t, ctx)

			if end == "denied" {
				resp, err := http.Get(active.Callback + "?" + url.Values{"hub.mode": {"denied"}, "hub.topic": {active.Topic}}.Encode())
				if err != nil {
					t.Fatalf("denial: %v", err)
				}
				resp.Body.Close()
			} else {
				sub.Forget(active)
			}

			if _, err := store.Get(ctx, active.Topic, active.Callback); !errors.Is(err, websub.ErrUnknownSubscription) {
				t.Errorf("Get = %v, want ErrUnknownSubscription", err)
			}
		})
	}
}

func TestRestoreSkipsForeignAndEndedRecords(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()

	foreign := websub.Subscription{Topic: "https://example.com/feed", Callback: "https://elsewhere.example/websub/a", State: websub.StateActive}
	expired := websub.Subscription{Topic: "https://example.com/feed", Callback: callback + "b", State: websub.StateUnsubscribed, ExpiresAt: time.Now().Add(-time.Hour)}
	for _, sub := range []websub.Subscription{foreign, expired} {
		if err := store.Save(ctx, sub); err != nil {
			t.Fatal(err)
		}
	}

	sub := newStoredSubscriber(t, callback, store, current)
	if n := len(sub.Subscriptions()); n != 0 {
		t.Errorf("loaded %d subscriptions, want 0", n)
	}
	if _, err := store.Get(ctx, foreign.Topic, foreign.Callback); err != nil {
		t.Errorf("another subscriber's record was touched: %v", err)
	}
	// Deleted in the background, so as not to delay startup.
	waitFor(t, "the ended record to be deleted", func() bool {
		_, err := store.Get(ctx, expired.Topic, expired.Callback)
		return errors.Is(err, websub.ErrUnknownSubscription)
	})
}

// countingStore records how many queries a load makes.
type countingStore struct {
	websub.SubscriptionStore
	perTopic atomic.Int32
}

func (c *countingStore) ListByTopic(ctx context.Context, topic string) ([]websub.Subscription, error) {
	c.perTopic.Add(1)
	return c.SubscriptionStore.ListByTopic(ctx, topic)
}

// Startup has to stay quick with many topics, and loading a live subscription
// must not bother its hub.
func TestRestoreIsOneQueryAndSendsNothing(t *testing.T) {
	t.Parallel()

	for _, mode := range []websub.Mode{websub.ModeWebSub, websub.ModePuSH04} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()

			ctx := testContext(t)
			var requests atomic.Int32
			hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				requests.Add(1)
				w.WriteHeader(http.StatusAccepted)
			}))
			t.Cleanup(hub.Close)
			callback, current := restartableServer(t)
			store := &countingStore{SubscriptionStore: websub.NewMemoryStore()}

			want := 0
			for _, id := range []string{"a", "b", "c"} {
				sub := websub.Subscription{
					Topic:     "https://example.com/" + id,
					Hub:       hub.URL,
					Callback:  callback + id,
					Lease:     time.Hour,
					ExpiresAt: time.Now().Add(time.Hour),
					State:     websub.StateActive,
				}
				// Only 0.4 has permanent subscriptions.
				if mode == websub.ModePuSH04 && id == "c" {
					sub.Lease, sub.ExpiresAt = 0, time.Time{}
				}
				if err := store.Save(ctx, sub); err != nil {
					t.Fatal(err)
				}
				want++
			}

			s := newStoredSubscriber(t, callback, store, current, websub.WithMode(mode))
			if n := len(s.Subscriptions()); n != want {
				t.Errorf("loaded %d subscriptions, want %d", n, want)
			}
			if mode == websub.ModeWebSub && store.perTopic.Load() != 0 {
				t.Errorf("load made %d per topic queries, want none", store.perTopic.Load())
			}
			time.Sleep(300 * time.Millisecond)
			if n := requests.Load(); n != 0 {
				t.Errorf("startup sent %d requests to the hub, want none", n)
			}
		})
	}
}

// An overdue renewal that the hub accepts but never verifies must be tried
// again, not left pending until the lease runs out.
func TestRestoredSubscriptionKeepsRenewing(t *testing.T) {
	t.Parallel()

	// Accepts every request and never verifies any.
	var requests atomic.Int32
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusAccepted)
	}))
	t.Cleanup(hub.Close)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()
	if err := store.Save(testContext(t), websub.Subscription{
		Topic:     "https://example.com/feed",
		Hub:       hub.URL,
		Callback:  callback + "abc",
		Lease:     time.Hour,
		ExpiresAt: time.Now().Add(2 * time.Second),
		State:     websub.StateActive,
	}); err != nil {
		t.Fatal(err)
	}

	newStoredSubscriber(t, callback, store, current)

	waitFor(t, "a second renewal attempt", func() bool { return requests.Load() >= 2 })
}

type brokenStore struct{ websub.SubscriptionStore }

func (brokenStore) ListExpiring(context.Context, time.Time) ([]websub.Subscription, error) {
	return nil, errors.New("down")
}

func (brokenStore) Save(context.Context, websub.Subscription) error { return errors.New("down") }

func TestStoreFailuresAreReported(t *testing.T) {
	t.Parallel()

	if _, err := websub.NewSubscriber("https://example.com/websub/", websub.WithStore(brokenStore{})); err == nil {
		t.Error("NewSubscriber with an unreadable store succeeded")
	}

	hub := newTestHub(t)
	sub, _ := newTestSubscriber(t, nil, websub.WithStore(unwritableStore{websub.NewMemoryStore()}))
	if _, err := sub.Subscribe(testContext(t), "https://example.com/feed", websub.WithHub(hub.URL())); err == nil {
		t.Error("Subscribe succeeded though nothing could be saved")
	}
	if hub.lastForm() != nil {
		t.Error("the hub was asked for a subscription that was never saved")
	}
}

type unwritableStore struct{ websub.SubscriptionStore }

func (unwritableStore) Save(context.Context, websub.Subscription) error { return errors.New("down") }

func lapsedRecord(hub, callback string) websub.Subscription {
	return websub.Subscription{
		Topic:     "https://example.com/feed",
		Hub:       hub,
		Callback:  callback,
		Lease:     time.Hour,
		ExpiresAt: time.Now().Add(-24 * time.Hour),
		State:     websub.StateActive,
	}
}

func TestLapsedSubscriptionIsAskedForAgain(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	hub := newTestHub(t)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()
	saved := lapsedRecord(hub.URL(), callback+"abc")
	if err := store.Save(ctx, saved); err != nil {
		t.Fatal(err)
	}

	sub := newStoredSubscriber(t, callback, store, current)
	active, err := sub.Await(ctx, &saved)
	if err != nil || active.State != websub.StateActive {
		t.Fatalf("Await = %+v, %v; want active", active, err)
	}
	if got := hub.lastForm().Get("hub.callback"); got != saved.Callback {
		t.Errorf("callback = %q, want the saved one %q", got, saved.Callback)
	}
}

// A hub that refuses or is down must not cost the saved subscription.
func TestLapsedSubscriptionIsKeptWhileHubFails(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var requests atomic.Int32
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		http.Error(w, "down", http.StatusInternalServerError)
	}))
	t.Cleanup(hub.Close)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()
	saved := lapsedRecord(hub.URL, callback+"abc")
	saved.Lease = time.Second
	if err := store.Save(ctx, saved); err != nil {
		t.Fatal(err)
	}

	newStoredSubscriber(t, callback, store, current)
	waitFor(t, "a retry", func() bool { return requests.Load() >= 2 })
	if _, err := store.Get(ctx, saved.Topic, saved.Callback); err != nil {
		t.Errorf("record was dropped: %v", err)
	}
}

func TestLapsedSubscriptionWithoutAutoRenewIsKept(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()
	saved := lapsedRecord("https://hub.example", callback+"abc")
	if err := store.Save(ctx, saved); err != nil {
		t.Fatal(err)
	}

	sub := newStoredSubscriber(t, callback, store, current, websub.WithoutAutoRenew())
	subs := sub.Subscriptions()
	if len(subs) != 1 || subs[0].State != websub.StateExpired {
		t.Fatalf("Subscriptions = %+v, want one expired", subs)
	}
	if _, err := store.Get(ctx, saved.Topic, saved.Callback); err != nil {
		t.Errorf("record was dropped: %v", err)
	}
}

// Both a backlog after a restart and new subscriptions stay under the limit.
func TestRateLimitSpacesRequests(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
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
	waitFor(t, "every request", func() bool { return count() >= 5 })

	mu.Lock()
	defer mu.Unlock()
	// Five requests at 10 a second span 400ms, less a little for timing.
	if span := seen[4].Sub(seen[0]); span < 350*time.Millisecond {
		t.Errorf("five requests arrived within %v, want at least 400ms", span)
	}
}

func TestRateLimitIsValidated(t *testing.T) {
	t.Parallel()

	if _, err := websub.NewSubscriber("https://example.com/websub/", websub.WithRateLimit(-1)); err == nil {
		t.Error("a negative rate limit was accepted")
	}
}

// A hub outage that outlasts the lease must not end a stored subscription.
func TestSubscriptionRecoversFromOutageLongerThanLease(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var down atomic.Bool
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		form := url.Values{
			"hub.mode":          {"subscribe"},
			"hub.topic":         {r.FormValue("hub.topic")},
			"hub.challenge":     {"challenge"},
			"hub.lease_seconds": {"1"},
		}
		target := r.FormValue("hub.callback") + "?" + form.Encode()
		w.WriteHeader(http.StatusAccepted)
		go func() {
			if resp, err := http.Get(target); err == nil {
				resp.Body.Close()
			}
		}()
	}))
	t.Cleanup(hub.Close)
	store := websub.NewMemoryStore()
	sub, _ := newTestSubscriber(t, nil, websub.WithStore(store))
	t.Cleanup(func() { sub.Close() })

	active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	state := func() websub.SubscriptionState { return sub.Subscriptions()[0].State }

	down.Store(true)
	waitFor(t, "the lease to lapse", func() bool { return state() == websub.StatePending })
	if _, err := store.Get(ctx, active.Topic, active.Callback); err != nil {
		t.Errorf("record was dropped during the outage: %v", err)
	}

	down.Store(false)
	waitFor(t, "the subscription to return", func() bool { return state() == websub.StateActive })
}

func TestRetryAfterHoldsBackRequests(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var requests atomic.Int32
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if requests.Add(1) == 1 {
			w.Header().Set("Retry-After", "1")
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
	if waited := time.Since(start); waited < 900*time.Millisecond {
		t.Errorf("next request went after %v, want the second the hub asked for", waited)
	}
}

// verifyingHub verifies every subscription with a one second lease, and fails
// unsubscribe requests.
func verifyingHub(t *testing.T, subscribes *atomic.Int32, verify bool) *httptest.Server {
	t.Helper()

	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("hub.mode") == "unsubscribe" {
			http.Error(w, "not now", http.StatusInternalServerError)
			return
		}
		subscribes.Add(1)
		q := url.Values{
			"hub.mode":          {"subscribe"},
			"hub.topic":         {r.FormValue("hub.topic")},
			"hub.challenge":     {"challenge"},
			"hub.lease_seconds": {"1"},
		}
		target := r.FormValue("hub.callback") + "?" + q.Encode()
		w.WriteHeader(http.StatusAccepted)
		if !verify {
			return
		}
		go func() {
			if resp, err := http.Get(target); err == nil {
				resp.Body.Close()
			}
		}()
	}))
	t.Cleanup(hub.Close)
	return hub
}

// A refused unsubscribe leaves the subscription live, so it must go on being
// renewed, or it lapses anyway.
func TestFailedUnsubscribeKeepsRenewing(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var subscribes atomic.Int32
	hub := verifyingHub(t, &subscribes, true)
	sub, _ := newTestSubscriber(t, nil)
	t.Cleanup(func() { sub.Close() })

	active, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL))
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if err := sub.Unsubscribe(ctx, active); err == nil {
		t.Fatal("Unsubscribe succeeded against a failing hub")
	}
	before := subscribes.Load()
	waitFor(t, "another renewal", func() bool { return subscribes.Load() >= before+2 })
}

// The same for a request still awaiting verification: it has to be retried.
func TestFailedUnsubscribeKeepsPendingRequest(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var subscribes atomic.Int32
	hub := verifyingHub(t, &subscribes, false)
	sub, _ := newTestSubscriber(t, nil)
	t.Cleanup(func() { sub.Close() })

	pending, err := sub.Subscribe(ctx, "https://example.com/feed",
		websub.WithHub(hub.URL), websub.WithLease(time.Second))
	if err != nil {
		t.Fatalf("Subscribe: %v", err)
	}
	if err := sub.Unsubscribe(ctx, pending); err == nil {
		t.Fatal("Unsubscribe succeeded against a failing hub")
	}
	waitFor(t, "the request to be sent again", func() bool { return subscribes.Load() >= 2 })
	if code := verifyIntent(t, *pending, "subscribe"); code != http.StatusOK {
		t.Errorf("verification = %d, want 200", code)
	}
}

// Turning auto renewal back on picks up what had been left expired.
func TestSavedExpiredSubscriptionIsAskedForAgain(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	hub := newTestHub(t)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()
	saved := lapsedRecord(hub.URL(), callback+"abc")
	saved.State = websub.StateExpired
	if err := store.Save(ctx, saved); err != nil {
		t.Fatal(err)
	}

	sub := newStoredSubscriber(t, callback, store, current)
	active, err := sub.Await(ctx, &saved)
	if err != nil || active.State != websub.StateActive {
		t.Fatalf("Await = %+v, %v; want active", active, err)
	}
}
