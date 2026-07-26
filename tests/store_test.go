package tests

import (
	"errors"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// These cases become the shared storage/storetest suite once a second
// backend exists. Until then they hold the in-memory store to the contract
// every other backend will have to meet.

func TestMemoryStoreSaveGet(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	ctx := testContext(t)
	sub := websub.Subscription{
		Topic:    "https://example.com/feed",
		Hub:      "https://hub.example.com/",
		Callback: "https://sub.example.com/cb/1",
		Secret:   "s",
		Lease:    time.Hour,
	}

	if err := store.Save(ctx, sub); err != nil {
		t.Fatalf("Save: %v", err)
	}
	got, err := store.Get(ctx, sub.Topic, sub.Callback)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got != sub {
		t.Errorf("Get returned %+v, want %+v", got, sub)
	}
}

func TestMemoryStoreGetMissing(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	_, err := store.Get(testContext(t), "https://example.com/feed", "https://sub.example.com/cb/1")
	if !errors.Is(err, websub.ErrUnknownSubscription) {
		t.Fatalf("err = %v, want ErrUnknownSubscription", err)
	}
}

func TestMemoryStoreSaveReplaces(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	ctx := testContext(t)
	sub := websub.Subscription{
		Topic:    "https://example.com/feed",
		Callback: "https://sub.example.com/cb/1",
		Lease:    time.Hour,
	}
	if err := store.Save(ctx, sub); err != nil {
		t.Fatal(err)
	}

	// Re-subscribing to an active subscription is legal, and lands here as
	// an update rather than a second entry.
	sub.Lease = 2 * time.Hour
	if err := store.Save(ctx, sub); err != nil {
		t.Fatal(err)
	}

	subs, err := store.ListByTopic(ctx, sub.Topic)
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 1 {
		t.Fatalf("ListByTopic returned %d, want 1", len(subs))
	}
	if subs[0].Lease != 2*time.Hour {
		t.Errorf("lease = %v, want the updated value", subs[0].Lease)
	}
}

func TestMemoryStoreListByTopic(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	ctx := testContext(t)
	for i := range 3 {
		err := store.Save(ctx, websub.Subscription{
			Topic:    "https://example.com/feed",
			Callback: "https://sub.example.com/cb/" + strconv.Itoa(i),
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	if err := store.Save(ctx, websub.Subscription{Topic: "https://example.com/other", Callback: "https://sub.example.com/cb/x"}); err != nil {
		t.Fatal(err)
	}

	subs, err := store.ListByTopic(ctx, "https://example.com/feed")
	if err != nil {
		t.Fatal(err)
	}
	if len(subs) != 3 {
		t.Errorf("ListByTopic returned %d, want 3", len(subs))
	}

	empty, err := store.ListByTopic(ctx, "https://example.com/nothing")
	if err != nil {
		t.Fatal(err)
	}
	if len(empty) != 0 {
		t.Errorf("ListByTopic on an unknown topic returned %d, want 0", len(empty))
	}
}

func TestMemoryStoreDelete(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	ctx := testContext(t)
	sub := websub.Subscription{Topic: "https://example.com/feed", Callback: "https://sub.example.com/cb/1"}
	if err := store.Save(ctx, sub); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(ctx, sub.Topic, sub.Callback); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, err := store.Get(ctx, sub.Topic, sub.Callback); !errors.Is(err, websub.ErrUnknownSubscription) {
		t.Errorf("Get after Delete: err = %v, want ErrUnknownSubscription", err)
	}

	// Unsubscribe is idempotent, so deleting twice is not an error.
	if err := store.Delete(ctx, sub.Topic, sub.Callback); err != nil {
		t.Errorf("second Delete: %v", err)
	}
	if err := store.Delete(ctx, "https://example.com/nothing", "nobody"); err != nil {
		t.Errorf("Delete of an unknown topic: %v", err)
	}
}

func TestMemoryStoreListExpiring(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	ctx := testContext(t)
	now := time.Now()

	subs := map[string]time.Time{
		"before":    now.Add(-time.Minute),
		"exactly":   now,
		"after":     now.Add(time.Minute),
		"permanent": {},
	}
	for name, expires := range subs {
		err := store.Save(ctx, websub.Subscription{
			Topic:     "https://example.com/feed",
			Callback:  "https://sub.example.com/cb/" + name,
			ExpiresAt: expires,
		})
		if err != nil {
			t.Fatal(err)
		}
	}

	got, err := store.ListExpiring(ctx, now)
	if err != nil {
		t.Fatal(err)
	}
	// Strictly before, so the one expiring exactly at the boundary is not
	// included, and a permanent subscription never is.
	if len(got) != 1 {
		t.Fatalf("ListExpiring returned %d, want 1: %+v", len(got), got)
	}
	if got[0].Callback != "https://sub.example.com/cb/before" {
		t.Errorf("returned %q", got[0].Callback)
	}
}

func TestMemoryStoreConcurrentAccess(t *testing.T) {
	t.Parallel()

	store := websub.NewMemoryStore()
	ctx := testContext(t)

	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			callback := "https://sub.example.com/cb/" + strconv.Itoa(i)
			sub := websub.Subscription{
				Topic:     "https://example.com/feed",
				Callback:  callback,
				ExpiresAt: time.Now().Add(time.Hour),
			}
			for range 20 {
				if err := store.Save(ctx, sub); err != nil {
					t.Error(err)
					return
				}
				if _, err := store.ListByTopic(ctx, sub.Topic); err != nil {
					t.Error(err)
					return
				}
				if _, err := store.ListExpiring(ctx, time.Now().Add(2*time.Hour)); err != nil {
					t.Error(err)
					return
				}
				if err := store.Delete(ctx, sub.Topic, callback); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
}

func TestSubscriptionExpired(t *testing.T) {
	t.Parallel()

	now := time.Now()
	cases := map[string]struct {
		sub  websub.Subscription
		want bool
	}{
		"expired":   {websub.Subscription{ExpiresAt: now.Add(-time.Second)}, true},
		"active":    {websub.Subscription{ExpiresAt: now.Add(time.Second)}, false},
		"permanent": {websub.Subscription{}, false},
	}
	for name, tc := range cases {
		if got := tc.sub.Expired(now); got != tc.want {
			t.Errorf("%s: Expired = %v, want %v", name, got, tc.want)
		}
	}
}
