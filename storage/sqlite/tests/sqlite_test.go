// Package tests runs the shared storage conformance suite against the
// SQLite backend.
package tests

import (
	"context"
	"path/filepath"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
	websubsqlite "github.com/Jazzmoon/websub/storage/sqlite"
	"github.com/Jazzmoon/websub/storage/storetest"
)

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// newStore gives each case its own database file. A shared in-memory
// database would work too, but a file exercises the same code path a
// deployment uses, including the on-disk schema.
func newStore(t *testing.T) *websubsqlite.Store {
	t.Helper()

	dsn := "file:" + filepath.ToSlash(filepath.Join(t.TempDir(), "websub.db"))
	store, err := websubsqlite.Open(testContext(t), dsn)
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

func TestSchemaIsIdempotent(t *testing.T) {
	t.Parallel()

	// Opening an existing database must not fail or wipe it, since that is
	// what every restart does.
	ctx := testContext(t)
	dsn := "file:" + filepath.ToSlash(filepath.Join(t.TempDir(), "websub.db"))

	first, err := websubsqlite.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	sub := websub.Subscription{
		Topic:    "https://example.com/feed",
		Callback: "https://sub.example.com/cb/1",
		State:    websub.StateActive,
	}
	if err := first.Save(ctx, sub); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	second, err := websubsqlite.Open(ctx, dsn)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	t.Cleanup(func() { second.Close() })

	if _, err := second.Get(ctx, sub.Topic, sub.Callback); err != nil {
		t.Errorf("the subscription did not survive a reopen: %v", err)
	}
}

func TestWithTable(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	dsn := "file:" + filepath.ToSlash(filepath.Join(t.TempDir(), "websub.db"))

	// Two stores in one database must not see each other's rows.
	first, err := websubsqlite.Open(ctx, dsn, websubsqlite.WithTable("subs_one"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { first.Close() })

	second, err := websubsqlite.Open(ctx, dsn, websubsqlite.WithTable("subs_two"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { second.Close() })

	sub := websub.Subscription{
		Topic:    "https://example.com/feed",
		Callback: "https://sub.example.com/cb/1",
	}
	if err := first.Save(ctx, sub); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Get(ctx, sub.Topic, sub.Callback); err == nil {
		t.Error("a subscription saved in one table was visible in another")
	}
}

func TestRejectsUnsafeTableName(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	dsn := "file:" + filepath.ToSlash(filepath.Join(t.TempDir(), "websub.db"))

	// A table name cannot be a bound parameter, so it is interpolated. It
	// has to be validated for that to be safe.
	for _, name := range []string{
		"",
		"subs; DROP TABLE websub_subscriptions",
		"subs subs",
		`subs"`,
		"1subs",
	} {
		if _, err := websubsqlite.Open(ctx, dsn, websubsqlite.WithTable(name)); err == nil {
			t.Errorf("WithTable(%q) was accepted", name)
		}
	}
}
