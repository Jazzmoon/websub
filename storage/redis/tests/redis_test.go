// Package tests runs the shared storage conformance suite against a real
// Redis server, started with testcontainers.
//
// A fake would not exercise the Lua script, the transaction semantics, or
// the sorted set range query, which is where this backend's correctness
// actually lives.
package tests

import (
	"context"
	"os"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/Jazzmoon/websub"
	websubredis "github.com/Jazzmoon/websub/storage/redis"
	"github.com/Jazzmoon/websub/storage/storetest"
)

// The container is package scoped, not test scoped. Cases run in parallel
// and share it, so tearing it down when any one of them finishes would pull
// the server out from under the others.
var (
	url      string
	startErr error
	prefixes atomic.Int64
)

func TestMain(m *testing.M) {
	container := startRedis()
	code := m.Run()

	if container != nil {
		testcontainers.TerminateContainer(container)
	}
	os.Exit(code)
}

func startRedis() *tcredis.RedisContainer {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	container, err := tcredis.Run(ctx, "redis:7-alpine")
	if err != nil {
		startErr = err
		return container
	}
	url, startErr = container.ConnectionString(ctx)
	return container
}

// skipOrFail keeps the suite runnable on a machine without Docker, without
// letting CI quietly report success for tests that never ran.
func skipOrFail(t *testing.T, err error) {
	t.Helper()

	if os.Getenv("CI") != "" {
		t.Fatalf("redis container did not start: %v", err)
	}
	t.Skipf("skipping: no usable Docker daemon (%v). These tests need one; see docs/storage.md", err)
}

// newStore gives each case its own key prefix, which isolates them without
// the cost of a server each.
func newStore(t *testing.T) *websubredis.Store {
	t.Helper()

	if startErr != nil {
		skipOrFail(t, startErr)
	}

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)

	prefix := "test" + strconv.FormatInt(prefixes.Add(1), 10)
	store, err := websubredis.Open(ctx, url, websubredis.WithPrefix(prefix))
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(func() {
		if err := store.Close(); err != nil {
			t.Errorf("Close: %v", err)
		}
	})
	return store
}

func TestStore(t *testing.T) {
	t.Parallel()

	storetest.Run(t, func(t *testing.T) websub.SubscriptionStore {
		return newStore(t)
	})
}

// TestDeleteForgetsEmptyTopics covers the one piece of bookkeeping this
// backend has to do by hand. The topic set is maintained separately from the
// subscriptions, so removing a topic's last subscriber has to remove the
// topic too, or Topics reports one that has no subscribers.
func TestDeleteForgetsEmptyTopics(t *testing.T) {
	t.Parallel()

	store := newStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)

	const topic = "https://example.com/feed"
	first := websub.Subscription{Topic: topic, Callback: "https://sub.example.com/cb/1"}
	second := websub.Subscription{Topic: topic, Callback: "https://sub.example.com/cb/2"}

	for _, sub := range []websub.Subscription{first, second} {
		if err := store.Save(ctx, sub); err != nil {
			t.Fatal(err)
		}
	}

	if err := store.Delete(ctx, topic, first.Callback); err != nil {
		t.Fatal(err)
	}
	topics, err := store.Topics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(topics) != 1 {
		t.Fatalf("Topics = %v, want the topic to remain while it still has a subscriber", topics)
	}

	if err := store.Delete(ctx, topic, second.Callback); err != nil {
		t.Fatal(err)
	}
	topics, err = store.Topics(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(topics) != 0 {
		t.Errorf("Topics = %v, want it empty once the last subscriber went", topics)
	}
}

// TestPermanentSubscriptionLeavesExpiryIndex covers the other piece of
// bookkeeping: a subscription that becomes permanent has to come back out of
// the sorted set, or the sweep collects it later.
func TestPermanentSubscriptionLeavesExpiryIndex(t *testing.T) {
	t.Parallel()

	store := newStore(t)
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)

	sub := websub.Subscription{
		Topic:     "https://example.com/feed",
		Callback:  "https://sub.example.com/cb/1",
		Lease:     time.Hour,
		ExpiresAt: time.Now().Add(-time.Hour),
	}
	if err := store.Save(ctx, sub); err != nil {
		t.Fatal(err)
	}
	if expiring, err := store.ListExpiring(ctx, time.Now()); err != nil {
		t.Fatal(err)
	} else if len(expiring) != 1 {
		t.Fatalf("ListExpiring returned %d entries, want 1", len(expiring))
	}

	// Re-subscribed with no lease at all, which under PubSubHubbub 0.4 means
	// it never expires.
	sub.Lease = 0
	sub.ExpiresAt = time.Time{}
	if err := store.Save(ctx, sub); err != nil {
		t.Fatal(err)
	}

	expiring, err := store.ListExpiring(ctx, time.Now().Add(24*time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if len(expiring) != 0 {
		t.Errorf("ListExpiring returned %d entries, want the permanent subscription gone from the index", len(expiring))
	}
}

func TestRejectsEmptyPrefix(t *testing.T) {
	t.Parallel()

	if startErr != nil {
		skipOrFail(t, startErr)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)

	if _, err := websubredis.Open(ctx, url, websubredis.WithPrefix("")); err == nil {
		t.Error("an empty key prefix was accepted")
	}
}
