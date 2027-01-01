package subscriber_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

// A process that restarts keeps its callback URL, and the hub keeps delivering
// to the callbacks it verified. A subscriber given a store should still accept
// that content and know about the subscription.
func TestSubscriptionSurvivesRestart(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := internal.NewTestHub(t)
	topic := internal.NewTestTopic(t, hub.URL())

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
	if _, err := internal.SubscribeAndAwait(ctx, first, topic.URL()); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	hub.AwaitSettled(t, ctx)
	first.Close()

	second := start()
	got := make(chan string, 1)
	second.OnNotify(func(_ *websub.Subscription, _ string, body []byte) { got <- string(body) })

	hub.Publish(t, topic.URL(), "text/plain", "after restart")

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

func TestPendingRequestsSurviveRestart(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := internal.NewTestHub(t)
	hub.HoldVerification = true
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

			ctx := internal.TestContext(t)
			hub := internal.NewTestHub(t)
			store := websub.NewMemoryStore()
			sub, _ := internal.NewTestSubscriber(t, nil, websub.WithStore(store))
			t.Cleanup(func() { sub.Close() })

			active, err := internal.SubscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL()))
			if err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			hub.AwaitSettled(t, ctx)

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

	ctx := internal.TestContext(t)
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
	internal.WaitFor(t, "the ended record to be deleted", func() bool {
		_, err := store.Get(ctx, expired.Topic, expired.Callback)
		return errors.Is(err, websub.ErrUnknownSubscription)
	})
}

// Startup has to stay quick with many topics, and loading a live subscription
// must not bother its hub.
func TestRestoreIsOneQueryAndSendsNothing(t *testing.T) {
	t.Parallel()

	for _, mode := range []websub.Mode{websub.ModeWebSub, websub.ModePuSH04} {
		t.Run(mode.String(), func(t *testing.T) {
			t.Parallel()

			ctx := internal.TestContext(t)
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
	if err := store.Save(internal.TestContext(t), websub.Subscription{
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

	internal.WaitFor(t, "a second renewal attempt", func() bool { return requests.Load() >= 2 })
}

func TestStoreFailuresAreReported(t *testing.T) {
	t.Parallel()

	if _, err := websub.NewSubscriber("https://example.com/websub/", websub.WithStore(brokenStore{})); err == nil {
		t.Error("NewSubscriber with an unreadable store succeeded")
	}

	hub := internal.NewTestHub(t)
	sub, _ := internal.NewTestSubscriber(t, nil, websub.WithStore(unwritableStore{websub.NewMemoryStore()}))
	if _, err := sub.Subscribe(internal.TestContext(t), "https://example.com/feed", websub.WithHub(hub.URL())); err == nil {
		t.Error("Subscribe succeeded though nothing could be saved")
	}
	if hub.LastForm() != nil {
		t.Error("the hub was asked for a subscription that was never saved")
	}
}

func TestLapsedSubscriptionIsAskedForAgain(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := internal.NewTestHub(t)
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
	if got := hub.LastForm().Get("hub.callback"); got != saved.Callback {
		t.Errorf("callback = %q, want the saved one %q", got, saved.Callback)
	}
}

// A hub that refuses or is down must not cost the saved subscription.
func TestLapsedSubscriptionIsKeptWhileHubFails(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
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
	internal.WaitFor(t, "a retry", func() bool { return requests.Load() >= 2 })
	if _, err := store.Get(ctx, saved.Topic, saved.Callback); err != nil {
		t.Errorf("record was dropped: %v", err)
	}
}

func TestLapsedSubscriptionWithoutAutoRenewIsKept(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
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

// Turning auto renewal back on picks up what had been left expired.
func TestSavedExpiredSubscriptionIsAskedForAgain(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := internal.NewTestHub(t)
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

// Once Close returns, the caller may close the store.
func TestCloseWaitsForStoreWork(t *testing.T) {
	t.Parallel()

	callback, current := restartableServer(t)
	store := &slowStore{SubscriptionStore: websub.NewMemoryStore()}
	ended := lapsedRecord("https://hub.example", callback+"abc")
	ended.State = websub.StateUnsubscribed
	if err := store.Save(internal.TestContext(t), ended); err != nil {
		t.Fatal(err)
	}

	sub := newStoredSubscriber(t, callback, store, current)
	internal.WaitFor(t, "a delete to start", func() bool { return store.busy.Load() > 0 })
	sub.Close()
	if n := store.busy.Load(); n != 0 {
		t.Errorf("Close returned with %d store calls under way", n)
	}
}

func TestLapsedPendingRequestWithoutAutoRenew(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	hub := newScriptedHub(t, "3600", 0)
	callback, current := restartableServer(t)
	store := websub.NewMemoryStore()
	saved := lapsedRecord(hub.URL, callback+"abc")
	saved.State = websub.StatePending
	if err := store.Save(ctx, saved); err != nil {
		t.Fatal(err)
	}

	sub := newStoredSubscriber(t, callback, store, current, websub.WithoutAutoRenew())
	time.Sleep(200 * time.Millisecond)
	if n := hub.count("subscribe"); n != 0 || stateOf(sub) != websub.StateExpired {
		t.Errorf("requests = %d, state = %v; want none and expired", n, stateOf(sub))
	}
}
