// Package tests runs the shared storage conformance suite against a real
// PostgreSQL server, started with testcontainers.
//
// A fake or an in-memory substitute would not tell us whether the upsert
// survives concurrent writers, whether the expiry predicate uses the index,
// or whether a topic containing a quote round trips. Those are the things
// that go wrong.
package tests

import (
	"context"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/testcontainers/testcontainers-go"
	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/Jazzmoon/websub"
	websubpostgres "github.com/Jazzmoon/websub/storage/postgres"
	"github.com/Jazzmoon/websub/storage/storetest"
)

// The container is package scoped, not test scoped. Cases run in parallel
// and share it, so tearing it down when any one of them finishes would pull
// the server out from under the others.
var (
	dsn      string
	startErr error
)

func TestMain(m *testing.M) {
	pg := startPostgres()
	code := m.Run()

	if pg != nil {
		testcontainers.TerminateContainer(pg)
	}
	os.Exit(code)
}

func startPostgres() *tcpostgres.PostgresContainer {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()

	pg, err := tcpostgres.Run(ctx, "postgres:17-alpine",
		tcpostgres.WithDatabase("websub"),
		tcpostgres.WithUsername("websub"),
		tcpostgres.WithPassword("websub"),
		testcontainers.WithWaitStrategy(
			wait.ForLog("database system is ready to accept connections").
				WithOccurrence(2).
				WithStartupTimeout(2*time.Minute),
		),
	)
	if err != nil {
		startErr = err
		return pg
	}
	dsn, startErr = pg.ConnectionString(ctx, "sslmode=disable")
	return pg
}

// container returns the shared connection string. Each case gets its own
// table rather than its own server, which is far faster and still isolates
// them.
func container(t *testing.T) string {
	t.Helper()

	if startErr != nil {
		skipOrFail(t, startErr)
	}
	return dsn
}

// skipOrFail keeps the suite runnable on a machine without Docker, without
// letting CI quietly report success for tests that never ran.
func skipOrFail(t *testing.T, err error) {
	t.Helper()

	if os.Getenv("CI") != "" {
		t.Fatalf("postgres container did not start: %v", err)
	}
	t.Skipf("skipping: no usable Docker daemon (%v). These tests need one; see docs/storage.md", err)
}

var tableSeq atomic.Int64

func newStore(t *testing.T) *websubpostgres.Store {
	t.Helper()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)

	table := "subs_" + strconv.FormatInt(tableSeq.Add(1), 10)
	store, err := websubpostgres.Open(ctx, container(t), websubpostgres.WithTable(table))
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

// TestMigrationMatchesSchema stops the checked in SQL drifting from what the
// store creates for itself. If they disagree, a deployment running the
// migration by hand gets a different table from one that does not.
func TestMigrationMatchesSchema(t *testing.T) {
	t.Parallel()

	raw, err := os.ReadFile("../migrations/0001_init.sql")
	if err != nil {
		t.Fatal(err)
	}

	// The file carries a comment header the generated schema does not.
	file := raw[strings.Index(string(raw), "CREATE TABLE"):]
	if normalize(string(file)) != normalize(websubpostgres.Schema(websubpostgres.DefaultTable)) {
		t.Errorf("migrations/0001_init.sql has drifted from Schema(DefaultTable):\n--- file ---\n%s\n--- schema ---\n%s",
			file, websubpostgres.Schema(websubpostgres.DefaultTable))
	}
}

func normalize(sql string) string {
	return strings.Join(strings.Fields(sql), " ")
}

func TestSchemaIsIdempotent(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)

	table := "subs_idempotent_" + strconv.FormatInt(tableSeq.Add(1), 10)
	sub := websub.Subscription{
		Topic:    "https://example.com/feed",
		Callback: "https://sub.example.com/cb/1",
		State:    websub.StateActive,
	}

	first, err := websubpostgres.Open(ctx, container(t), websubpostgres.WithTable(table))
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	if err := first.Save(ctx, sub); err != nil {
		t.Fatal(err)
	}
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}

	// Restarting must not fail on the existing table or wipe it.
	second, err := websubpostgres.Open(ctx, container(t), websubpostgres.WithTable(table))
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	t.Cleanup(func() { second.Close() })

	if _, err := second.Get(ctx, sub.Topic, sub.Callback); err != nil {
		t.Errorf("the subscription did not survive a restart: %v", err)
	}
}

func TestRejectsUnsafeTableName(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)

	// A table name cannot be a bound parameter, so it is interpolated. It
	// has to be validated for that to be safe.
	for _, name := range []string{
		"",
		"subs; DROP TABLE websub_subscriptions",
		"subs subs",
		`subs"`,
		"1subs",
	} {
		if _, err := websubpostgres.Open(ctx, container(t), websubpostgres.WithTable(name)); err == nil {
			t.Errorf("WithTable(%q) was accepted", name)
		}
	}
}
