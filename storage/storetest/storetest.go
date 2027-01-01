// Package storetest is the conformance suite every
// [websub.SubscriptionStore] implementation must pass.
//
// A hub trusts its store completely: if the store drops a subscription, the
// subscriber silently stops receiving content, and if it returns a stale one
// the hub delivers to a callback that unsubscribed. None of that shows up in
// the hub's own tests, so it has to be caught here.
//
//	func TestStore(t *testing.T) {
//		storetest.Run(t, func(t *testing.T) websub.SubscriptionStore {
//			return newStoreForTest(t)
//		})
//	}
//
// Run it under -race. Several cases are concurrent on purpose.
package storetest

import (
	"context"
	"errors"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// NewStore returns a store to test. It is called once per case with an empty
// store, and must register its own cleanup.
//
// Backends that cannot cheaply create an isolated instance per case should
// return one that is namespaced, for example by a random key prefix or
// schema, rather than one shared across cases. The suite runs cases in
// parallel and assumes it has the store to itself.
type NewStore func(t *testing.T) websub.SubscriptionStore

// Run executes the full suite.
func Run(t *testing.T, newStore NewStore) {
	t.Helper()

	cases := map[string]func(*testing.T, NewStore){
		"save then get":                     testSaveGet,
		"get reports a missing entry":       testGetMissing,
		"save replaces":                     testSaveReplaces,
		"every field survives a round trip": testFieldsRoundTrip,
		"list by topic":                     testListByTopic,
		"topics":                            testTopics,
		"delete":                            testDelete,
		"delete is idempotent":              testDeleteIdempotent,
		"list expiring":                     testListExpiring,
		"awkward URLs are keys too":         testAwkwardURLs,
		"concurrent access":                 testConcurrent,
		"every state survives":              testStates,
		"everything with an expiry is listed by a distant ListExpiring": testListAll,
		"delete leaves the topic's others":                              testDeleteOne,
		"empty store":                                                   testEmpty,
		"unicode and long secrets":                                      testSecrets,
	}

	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			run(t, newStore)
		})
	}
}

// expiryTolerance is how far a stored ExpiresAt may drift from what was
// saved. Backends store timestamps at their own precision, and postgres
// truncates to microseconds, so exact equality is the wrong test. Lease
// durations are whole seconds on the wire, so this is far tighter than
// anything that could matter.
const expiryTolerance = time.Millisecond

func ctx(t *testing.T) context.Context {
	t.Helper()
	c, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	return c
}

func sub(topic, callback string) websub.Subscription {
	return websub.Subscription{
		Topic:    topic,
		Hub:      "https://hub.example.com/",
		Callback: callback,
		Lease:    time.Hour,
		State:    websub.StateActive,
	}
}

func testSaveGet(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	want := sub("https://example.com/feed", "https://sub.example.com/cb/1")

	if err := store.Save(c, want); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := store.Get(c, want.Topic, want.Callback)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.Topic != want.Topic || got.Callback != want.Callback {
		t.Errorf("Get returned %+v, want %+v", got, want)
	}
}

func testGetMissing(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)

	_, err := store.Get(c, "https://example.com/feed", "https://sub.example.com/cb/1")
	if !errors.Is(err, websub.ErrUnknownSubscription) {
		t.Fatalf("err = %v, want it to match ErrUnknownSubscription", err)
	}
}

func testSaveReplaces(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	s := sub("https://example.com/feed", "https://sub.example.com/cb/1")

	if err := store.Save(c, s); err != nil {
		t.Fatal(err)
	}
	// Re-subscribing to an active subscription is legal in both specs, and
	// must override rather than duplicate.
	s.Lease = 2 * time.Hour
	s.Secret = "rotated"
	if err := store.Save(c, s); err != nil {
		t.Fatal(err)
	}

	all, err := store.ListByTopic(c, s.Topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 1 {
		t.Fatalf("ListByTopic returned %d entries, want the second save to have replaced the first", len(all))
	}
	if all[0].Lease != 2*time.Hour {
		t.Errorf("lease = %v, want the updated value", all[0].Lease)
	}
	if all[0].Secret != "rotated" {
		t.Errorf("secret = %q, want the updated value", all[0].Secret)
	}
}

func testFieldsRoundTrip(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)

	want := websub.Subscription{
		Topic:     "https://example.com/feed",
		Hub:       "https://hub.example.com/hub",
		Callback:  "https://sub.example.com/cb/abc123",
		Secret:    "a secret with spaces, punctuation: and unicode é✓",
		Lease:     90 * time.Minute,
		ExpiresAt: time.Now().Add(90 * time.Minute),
		State:     websub.StateActive,
	}
	if err := store.Save(c, want); err != nil {
		t.Fatal(err)
	}

	got, err := store.Get(c, want.Topic, want.Callback)
	if err != nil {
		t.Fatal(err)
	}
	if got.Topic != want.Topic {
		t.Errorf("Topic = %q, want %q", got.Topic, want.Topic)
	}
	if got.Hub != want.Hub {
		t.Errorf("Hub = %q, want %q", got.Hub, want.Hub)
	}
	if got.Callback != want.Callback {
		t.Errorf("Callback = %q, want %q", got.Callback, want.Callback)
	}
	// A dropped secret turns an authenticated subscription into an
	// unauthenticated one silently, which is the worst way to lose a field.
	if got.Secret != want.Secret {
		t.Errorf("Secret = %q, want %q", got.Secret, want.Secret)
	}
	if got.Lease != want.Lease {
		t.Errorf("Lease = %v, want %v", got.Lease, want.Lease)
	}
	if got.State != want.State {
		t.Errorf("State = %v, want %v", got.State, want.State)
	}
	if drift := got.ExpiresAt.Sub(want.ExpiresAt).Abs(); drift > expiryTolerance {
		t.Errorf("ExpiresAt drifted by %v, want under %v", drift, expiryTolerance)
	}
}

func testListByTopic(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	const topic = "https://example.com/feed"

	var want []string
	for i := range 3 {
		callback := "https://sub.example.com/cb/" + strconv.Itoa(i)
		want = append(want, callback)
		if err := store.Save(c, sub(topic, callback)); err != nil {
			t.Fatal(err)
		}
	}
	// A subscription to another topic must not leak into the results.
	if err := store.Save(c, sub("https://example.com/other", "https://sub.example.com/cb/x")); err != nil {
		t.Fatal(err)
	}

	got, err := store.ListByTopic(c, topic)
	if err != nil {
		t.Fatal(err)
	}
	var callbacks []string
	for _, s := range got {
		callbacks = append(callbacks, s.Callback)
		if s.Topic != topic {
			t.Errorf("got a subscription for %q", s.Topic)
		}
	}
	slices.Sort(callbacks)
	if !slices.Equal(callbacks, want) {
		t.Errorf("callbacks = %v, want %v", callbacks, want)
	}

	empty, err := store.ListByTopic(c, "https://example.com/nothing")
	if err != nil {
		t.Fatalf("ListByTopic on an unknown topic: %v", err)
	}
	if len(empty) != 0 {
		t.Errorf("ListByTopic on an unknown topic returned %d entries", len(empty))
	}
}

func testTopics(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)

	if topics, err := store.Topics(c); err != nil {
		t.Fatalf("Topics on an empty store: %v", err)
	} else if len(topics) != 0 {
		t.Errorf("Topics on an empty store returned %v", topics)
	}

	want := []string{"https://example.com/a", "https://example.com/b"}
	for i, topic := range want {
		// Two subscribers on one topic must still be one topic.
		for j := range 2 {
			callback := "https://sub.example.com/cb/" + strconv.Itoa(i) + "-" + strconv.Itoa(j)
			if err := store.Save(c, sub(topic, callback)); err != nil {
				t.Fatal(err)
			}
		}
	}

	got, err := store.Topics(c)
	if err != nil {
		t.Fatal(err)
	}
	slices.Sort(got)
	if !slices.Equal(got, want) {
		t.Errorf("Topics = %v, want %v", got, want)
	}
}

func testDelete(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	s := sub("https://example.com/feed", "https://sub.example.com/cb/1")
	other := sub("https://example.com/feed", "https://sub.example.com/cb/2")

	for _, entry := range []websub.Subscription{s, other} {
		if err := store.Save(c, entry); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Delete(c, s.Topic, s.Callback); err != nil {
		t.Fatalf("Delete: %v", err)
	}

	if _, err := store.Get(c, s.Topic, s.Callback); !errors.Is(err, websub.ErrUnknownSubscription) {
		t.Errorf("Get after Delete: err = %v, want ErrUnknownSubscription", err)
	}
	// Deleting one subscriber must not take the topic's others with it.
	if _, err := store.Get(c, other.Topic, other.Callback); err != nil {
		t.Errorf("Delete removed another subscriber's subscription: %v", err)
	}
}

func testDeleteIdempotent(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	s := sub("https://example.com/feed", "https://sub.example.com/cb/1")

	if err := store.Save(c, s); err != nil {
		t.Fatal(err)
	}
	// Unsubscribe is idempotent and a hub may retry it, so none of these is
	// an error.
	if err := store.Delete(c, s.Topic, s.Callback); err != nil {
		t.Fatalf("first Delete: %v", err)
	}
	if err := store.Delete(c, s.Topic, s.Callback); err != nil {
		t.Errorf("second Delete: %v", err)
	}
	if err := store.Delete(c, "https://example.com/nothing", "https://nobody.example.com/"); err != nil {
		t.Errorf("Delete of an unknown subscription: %v", err)
	}
}

func testListExpiring(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	now := time.Now()

	entries := map[string]time.Time{
		"well-before": now.Add(-time.Hour),
		"just-before": now.Add(-time.Millisecond * 10),
		"exactly":     now,
		"just-after":  now.Add(time.Millisecond * 10),
		"well-after":  now.Add(time.Hour),
		"permanent":   {},
	}
	for name, expires := range entries {
		s := sub("https://example.com/feed", "https://sub.example.com/cb/"+name)
		s.ExpiresAt = expires
		if expires.IsZero() {
			s.Lease = 0
		}
		if err := store.Save(c, s); err != nil {
			t.Fatal(err)
		}
	}

	got, err := store.ListExpiring(c, now)
	if err != nil {
		t.Fatal(err)
	}

	var names []string
	for _, s := range got {
		names = append(names, s.Callback[len("https://sub.example.com/cb/"):])
	}
	slices.Sort(names)

	// Strictly before, so the one expiring exactly at the boundary is out,
	// and a permanent subscription is never returned at all.
	want := []string{"just-before", "well-before"}
	if !slices.Equal(names, want) {
		t.Errorf("ListExpiring returned %v, want %v", names, want)
	}

	// Far in the future everything with a lease is due, and permanent
	// subscriptions still are not.
	all, err := store.ListExpiring(c, now.Add(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 5 {
		t.Errorf("ListExpiring far in the future returned %d entries, want 5", len(all))
	}
	for _, s := range all {
		if s.ExpiresAt.IsZero() {
			t.Errorf("ListExpiring returned a permanent subscription: %+v", s)
		}
	}
}

// testAwkwardURLs covers the fact that topics and callbacks are opaque keys.
// They routinely carry query strings and occasionally worse, and a backend
// that concatenates them into a composite key or interpolates them into a
// query will fail exactly here.
func testAwkwardURLs(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)

	urls := []struct{ topic, callback string }{
		{"https://example.com/feed?format=atom&page=2", "https://sub.example.com/cb?id=1"},
		{"https://example.com/feed#fragment", "https://sub.example.com/cb/x:y"},
		{"https://example.com/café/feed", "https://sub.example.com/cb/✓"},
		{"https://example.com/a'b\"c", "https://sub.example.com/cb/%20"},
		{"https://example.com/feed/", "https://sub.example.com/cb/1"},
		{"https://example.com/feed", "https://sub.example.com/cb/1"},
	}
	for _, u := range urls {
		if err := store.Save(c, sub(u.topic, u.callback)); err != nil {
			t.Fatalf("Save(%q): %v", u.topic, err)
		}
	}

	for _, u := range urls {
		got, err := store.Get(c, u.topic, u.callback)
		if err != nil {
			t.Errorf("Get(%q, %q): %v", u.topic, u.callback, err)
			continue
		}
		if got.Topic != u.topic || got.Callback != u.callback {
			t.Errorf("Get(%q, %q) returned %q, %q", u.topic, u.callback, got.Topic, got.Callback)
		}
	}

	// Every topic above is distinct, including the last two, which differ
	// only by a trailing slash. A backend that normalizes URLs would merge
	// them and lose a subscription.
	topics, err := store.Topics(c)
	if err != nil {
		t.Fatal(err)
	}
	if len(topics) != len(urls) {
		t.Errorf("Topics returned %d entries, want %d: %v", len(topics), len(urls), topics)
	}
}

func testConcurrent(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	const topic = "https://example.com/feed"

	var wg sync.WaitGroup
	for i := range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()

			callback := "https://sub.example.com/cb/" + strconv.Itoa(i)
			s := sub(topic, callback)
			s.ExpiresAt = time.Now().Add(time.Hour)

			for range 10 {
				if err := store.Save(c, s); err != nil {
					t.Errorf("Save: %v", err)
					return
				}
				if _, err := store.ListByTopic(c, topic); err != nil {
					t.Errorf("ListByTopic: %v", err)
					return
				}
				if _, err := store.Topics(c); err != nil {
					t.Errorf("Topics: %v", err)
					return
				}
				if _, err := store.ListExpiring(c, time.Now().Add(2*time.Hour)); err != nil {
					t.Errorf("ListExpiring: %v", err)
					return
				}
				if err := store.Delete(c, topic, callback); err != nil {
					t.Errorf("Delete: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

// A subscriber saves requests still in progress, so a backend has to keep
// whichever state it is given.
func testStates(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	states := []websub.SubscriptionState{
		websub.StatePending, websub.StateActive, websub.StateDenied,
		websub.StateExpired, websub.StateUnsubscribed,
	}
	for _, state := range states {
		want := sub("https://example.com/feed", "https://sub.example.com/cb/"+state.String())
		want.State = state
		if err := store.Save(c, want); err != nil {
			t.Fatalf("Save %v: %v", state, err)
		}
		got, err := store.Get(c, want.Topic, want.Callback)
		if err != nil {
			t.Fatalf("Get %v: %v", state, err)
		}
		if got.State != state {
			t.Errorf("state = %v, want %v", got.State, state)
		}
	}
}

// A subscriber loads everything it saved with one ListExpiring a century
// ahead, whatever state the records are in and whether or not they lapsed.
func testListAll(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	for i, expires := range []time.Duration{-24 * time.Hour, time.Hour, 30 * 24 * time.Hour} {
		s := sub("https://example.com/feed/"+strconv.Itoa(i), "https://sub.example.com/cb/"+strconv.Itoa(i))
		s.State = websub.SubscriptionState(i)
		s.ExpiresAt = time.Now().Add(expires)
		if err := store.Save(c, s); err != nil {
			t.Fatal(err)
		}
	}
	all, err := store.ListExpiring(c, time.Now().AddDate(100, 0, 0))
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 3 {
		t.Errorf("listed %d records, want 3", len(all))
	}
}

func testDeleteOne(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	const topic = "https://example.com/feed"
	for _, id := range []string{"a", "b"} {
		if err := store.Save(c, sub(topic, "https://sub.example.com/cb/"+id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Delete(c, topic, "https://sub.example.com/cb/a"); err != nil {
		t.Fatal(err)
	}
	left, err := store.ListByTopic(c, topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(left) != 1 || left[0].Callback != "https://sub.example.com/cb/b" {
		t.Errorf("left %+v, want only b", left)
	}
	topics, err := store.Topics(c)
	if err != nil || len(topics) != 1 {
		t.Errorf("Topics = %v, %v; want the one topic", topics, err)
	}
}

func testEmpty(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	if got, err := store.ListByTopic(c, "https://example.com/nothing"); err != nil || len(got) != 0 {
		t.Errorf("ListByTopic = %v, %v", got, err)
	}
	if got, err := store.Topics(c); err != nil || len(got) != 0 {
		t.Errorf("Topics = %v, %v", got, err)
	}
	if got, err := store.ListExpiring(c, time.Now().AddDate(100, 0, 0)); err != nil || len(got) != 0 {
		t.Errorf("ListExpiring = %v, %v", got, err)
	}
}

func testSecrets(t *testing.T, newStore NewStore) {
	store, c := newStore(t), ctx(t)
	for i, secret := range []string{"", "p\u00e4ssw\u00f6rd \u9375", "quote ' \" \\ %s ;--", strings.Repeat("x", websub.MaxSecretLength)} {
		want := sub("https://example.com/feed", "https://sub.example.com/cb/"+strconv.Itoa(i))
		want.Secret = secret
		if err := store.Save(c, want); err != nil {
			t.Fatalf("Save: %v", err)
		}
		got, err := store.Get(c, want.Topic, want.Callback)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if got.Secret != secret {
			t.Errorf("secret = %q, want %q", got.Secret, secret)
		}
	}
}
