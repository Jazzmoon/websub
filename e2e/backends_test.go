package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	tcpostgres "github.com/testcontainers/testcontainers-go/modules/postgres"
	tcredis "github.com/testcontainers/testcontainers-go/modules/redis"

	"github.com/Jazzmoon/websub"
	websubpostgres "github.com/Jazzmoon/websub/storage/postgres"
	websubredis "github.com/Jazzmoon/websub/storage/redis"
	websubsqlite "github.com/Jazzmoon/websub/storage/sqlite"
)

// backend makes empty stores. Each call gets its own namespace, so a hub and a
// subscriber never share records.
type backend struct {
	name string
	open func(t *testing.T) websub.SubscriptionStore
}

var names atomic.Int64

func name() string { return fmt.Sprintf("e2e_%d_%d", os.Getpid(), names.Add(1)) }

var backends = []backend{
	{"memory", func(*testing.T) websub.SubscriptionStore { return websub.NewMemoryStore() }},
	{"sqlite", func(t *testing.T) websub.SubscriptionStore {
		s, err := websubsqlite.Open(context.Background(), "file:"+filepath.ToSlash(filepath.Join(t.TempDir(), "e2e.db")))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}},
	{"redis", func(t *testing.T) websub.SubscriptionStore {
		s, err := websubredis.Open(context.Background(), server(t, redisURL), websubredis.WithPrefix(name()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}},
	{"postgres", func(t *testing.T) websub.SubscriptionStore {
		s, err := websubpostgres.Open(context.Background(), server(t, postgresURL), websubpostgres.WithTable(name()))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { s.Close() })
		return s
	}},
}

func server(t *testing.T, start func() (string, error)) string {
	t.Helper()
	url, err := start()
	if err != nil {
		if os.Getenv("E2E_REQUIRE_BACKENDS") != "" {
			t.Fatalf("backend unavailable: %v", err)
		}
		t.Skipf("backend unavailable: %v", err)
	}
	return url
}

// The containers are started once and left for testcontainers to reap.
var redisURL = sync.OnceValues(func() (url string, err error) {
	if url := os.Getenv("REDIS_URL"); url != "" {
		return url, nil
	}
	defer recovered(&err)
	ctx := context.Background()
	c, err := tcredis.Run(ctx, "redis:7-alpine")
	if err != nil {
		return "", err
	}
	return c.ConnectionString(ctx)
})

var postgresURL = sync.OnceValues(func() (url string, err error) {
	if url := os.Getenv("POSTGRES_URL"); url != "" {
		return url, nil
	}
	defer recovered(&err)
	ctx := context.Background()
	c, err := tcpostgres.Run(ctx, "postgres:17-alpine", tcpostgres.BasicWaitStrategies())
	if err != nil {
		return "", err
	}
	return c.ConnectionString(ctx, "sslmode=disable")
})

// recovered turns testcontainers panicking, which it does when there is no
// Docker at all, into an error.
func recovered(err *error) {
	if r := recover(); r != nil {
		*err = fmt.Errorf("%v", r)
	}
}
