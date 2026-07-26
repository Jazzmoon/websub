// Package websubpostgres stores hub subscriptions in PostgreSQL.
//
// It talks to postgres through [database/sql] with the [pgx] stdlib driver,
// so a caller that already has a *sql.DB can hand it over rather than opening
// a second pool.
//
//	store, err := websubpostgres.Open(ctx, os.Getenv("DATABASE_URL"))
//	if err != nil {
//		return err
//	}
//	defer store.Close()
//
//	hub, err := websub.NewHub("https://example.com/hub", websub.WithStore(store))
//
// This is the backend for a hub that has to survive a restart and take
// concurrent writes. See the sqlite backend for single binary deployments,
// and redis for state that can be lost.
//
// The schema is plain SQL, in migrations/. There is no ORM and no migration
// framework: one table and one index do not need either.
//
// [pgx]: https://pkg.go.dev/github.com/jackc/pgx/v5
package websubpostgres

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/Jazzmoon/websub"
)

// DefaultTable is the table subscriptions live in.
const DefaultTable = "websub_subscriptions"

// Store is a [websub.SubscriptionStore] backed by PostgreSQL.
type Store struct {
	db    *sql.DB
	table string
	owned bool
}

// Option configures a [Store].
type Option func(*config)

type config struct {
	table  string
	schema bool
}

// WithTable sets the table name, which defaults to [DefaultTable]. Useful
// for sharing a database with an application's own tables, or for isolating
// tests from each other.
//
// The name is interpolated into SQL, since a table name cannot be a bound
// parameter, so it is validated as an identifier and rejected otherwise.
func WithTable(name string) Option {
	return func(c *config) { c.table = name }
}

// WithoutSchema skips creating the table and index, for callers running the
// migrations in migrations/ themselves. That is the better choice in any
// deployment where the application does not own DDL privileges.
func WithoutSchema() Option {
	return func(c *config) { c.schema = false }
}

// Open connects using dsn, which is a postgres connection URL or keyword
// string, and returns a store that owns the connection pool.
func Open(ctx context.Context, dsn string, opts ...Option) (*Store, error) {
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, fmt.Errorf("websub/postgres: opening: %w", err)
	}
	if err := db.PingContext(ctx); err != nil {
		db.Close()
		return nil, fmt.Errorf("websub/postgres: connecting: %w", err)
	}

	store, err := New(ctx, db, opts...)
	if err != nil {
		db.Close()
		return nil, err
	}
	store.owned = true
	return store, nil
}

// New returns a store using an existing pool, which it does not close.
func New(ctx context.Context, db *sql.DB, opts ...Option) (*Store, error) {
	cfg := config{table: DefaultTable, schema: true}
	for _, opt := range opts {
		opt(&cfg)
	}
	if err := validateIdentifier(cfg.table); err != nil {
		return nil, err
	}

	store := &Store{db: db, table: cfg.table}
	if cfg.schema {
		if _, err := db.ExecContext(ctx, Schema(cfg.table)); err != nil {
			return nil, fmt.Errorf("websub/postgres: creating schema: %w", err)
		}
	}
	return store, nil
}

// Close releases the pool if this store opened it, and does nothing if the
// handle was supplied by the caller.
func (s *Store) Close() error {
	if !s.owned {
		return nil
	}
	return s.db.Close()
}

// Schema returns the statements this backend needs. migrations/0001_init.sql
// is this output for [DefaultTable], and a test keeps the two in step.
//
// The lease is stored in nanoseconds rather than as an interval because a Go
// [time.Duration] is nanoseconds and a store must not quietly round what it
// was handed. The protocol only ever carries whole seconds, but nothing
// stops a caller setting a finer lease.
func Schema(table string) string {
	return fmt.Sprintf(`CREATE TABLE IF NOT EXISTS %[1]s (
	topic      text        NOT NULL,
	callback   text        NOT NULL,
	hub        text        NOT NULL DEFAULT '',
	secret     text        NOT NULL DEFAULT '',
	lease_ns   bigint      NOT NULL DEFAULT 0,
	expires_at timestamptz,
	state      smallint    NOT NULL DEFAULT 0,
	PRIMARY KEY (topic, callback)
);

-- Every publish lists a topic's subscribers, and the sweep for expired
-- leases scans by expiry. Those are the only two access patterns.
CREATE INDEX IF NOT EXISTS %[1]s_expires_at ON %[1]s (expires_at) WHERE expires_at IS NOT NULL;
`, table)
}

// Save writes sub, replacing any existing entry for the same topic and
// callback.
func (s *Store) Save(ctx context.Context, sub websub.Subscription) error {
	const query = `
INSERT INTO %[1]s (topic, callback, hub, secret, lease_ns, expires_at, state)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (topic, callback) DO UPDATE SET
	hub = EXCLUDED.hub,
	secret = EXCLUDED.secret,
	lease_ns = EXCLUDED.lease_ns,
	expires_at = EXCLUDED.expires_at,
	state = EXCLUDED.state`

	_, err := s.db.ExecContext(ctx, fmt.Sprintf(query, s.table),
		sub.Topic, sub.Callback, sub.Hub, sub.Secret,
		int64(sub.Lease), expiry(sub.ExpiresAt), int(sub.State))
	if err != nil {
		return fmt.Errorf("websub/postgres: saving %s: %w", sub.Callback, err)
	}
	return nil
}

// Get returns the subscription for topic and callback, or an error matching
// [websub.ErrUnknownSubscription].
func (s *Store) Get(ctx context.Context, topic, callback string) (websub.Subscription, error) {
	const query = `
SELECT topic, callback, hub, secret, lease_ns, expires_at, state
FROM %[1]s WHERE topic = $1 AND callback = $2`

	sub, err := scan(s.db.QueryRowContext(ctx, fmt.Sprintf(query, s.table), topic, callback))
	if errors.Is(err, sql.ErrNoRows) {
		return websub.Subscription{}, fmt.Errorf("websub/postgres: %w: %s", websub.ErrUnknownSubscription, callback)
	}
	if err != nil {
		return websub.Subscription{}, fmt.Errorf("websub/postgres: reading %s: %w", callback, err)
	}
	return sub, nil
}

// Delete removes the subscription for topic and callback. Removing one that
// does not exist is not an error.
func (s *Store) Delete(ctx context.Context, topic, callback string) error {
	query := fmt.Sprintf(`DELETE FROM %s WHERE topic = $1 AND callback = $2`, s.table)
	if _, err := s.db.ExecContext(ctx, query, topic, callback); err != nil {
		return fmt.Errorf("websub/postgres: deleting %s: %w", callback, err)
	}
	return nil
}

// ListByTopic returns every subscription for topic.
func (s *Store) ListByTopic(ctx context.Context, topic string) ([]websub.Subscription, error) {
	const query = `
SELECT topic, callback, hub, secret, lease_ns, expires_at, state
FROM %[1]s WHERE topic = $1`

	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(query, s.table), topic)
	if err != nil {
		return nil, fmt.Errorf("websub/postgres: listing %s: %w", topic, err)
	}
	return collect(rows)
}

// Topics returns every topic with at least one subscription.
func (s *Store) Topics(ctx context.Context) ([]string, error) {
	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(`SELECT DISTINCT topic FROM %s`, s.table))
	if err != nil {
		return nil, fmt.Errorf("websub/postgres: listing topics: %w", err)
	}
	defer rows.Close()

	var topics []string
	for rows.Next() {
		var topic string
		if err := rows.Scan(&topic); err != nil {
			return nil, fmt.Errorf("websub/postgres: listing topics: %w", err)
		}
		topics = append(topics, topic)
	}
	return topics, rows.Err()
}

// ListExpiring returns every subscription whose lease elapses strictly
// before the given time. Permanent subscriptions are never returned.
func (s *Store) ListExpiring(ctx context.Context, before time.Time) ([]websub.Subscription, error) {
	const query = `
SELECT topic, callback, hub, secret, lease_ns, expires_at, state
FROM %[1]s WHERE expires_at IS NOT NULL AND expires_at < $1`

	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(query, s.table), before)
	if err != nil {
		return nil, fmt.Errorf("websub/postgres: listing expiring subscriptions: %w", err)
	}
	return collect(rows)
}

type scanner interface{ Scan(dest ...any) error }

func scan(row scanner) (websub.Subscription, error) {
	var (
		sub       websub.Subscription
		leaseNS   int64
		expiresAt sql.NullTime
		state     int
	)
	err := row.Scan(&sub.Topic, &sub.Callback, &sub.Hub, &sub.Secret, &leaseNS, &expiresAt, &state)
	if err != nil {
		return websub.Subscription{}, err
	}

	sub.Lease = time.Duration(leaseNS)
	sub.State = websub.SubscriptionState(state)
	if expiresAt.Valid {
		sub.ExpiresAt = expiresAt.Time
	}
	return sub, nil
}

func collect(rows *sql.Rows) ([]websub.Subscription, error) {
	defer rows.Close()

	var subs []websub.Subscription
	for rows.Next() {
		sub, err := scan(rows)
		if err != nil {
			return nil, fmt.Errorf("websub/postgres: reading row: %w", err)
		}
		subs = append(subs, sub)
	}
	return subs, rows.Err()
}

// expiry maps a zero time, meaning a permanent subscription, to NULL, so
// that ListExpiring can exclude it with an index friendly predicate rather
// than a sentinel value someone will one day compare against.
func expiry(t time.Time) sql.NullTime {
	if t.IsZero() {
		return sql.NullTime{}
	}
	return sql.NullTime{Time: t, Valid: true}
}

func validateIdentifier(name string) error {
	if name == "" {
		return errors.New("websub/postgres: table name is empty")
	}
	for i, r := range name {
		alpha := r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
		if alpha || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return fmt.Errorf("websub/postgres: table name %q is not a plain identifier", name)
	}
	return nil
}
