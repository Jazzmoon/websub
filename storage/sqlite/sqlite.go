// Package websubsqlite stores hub subscriptions in SQLite.
//
// It uses [modernc.org/sqlite], a pure Go driver, so it cross compiles and
// needs no C toolchain. Builds with CGO_ENABLED=0 work.
//
//	store, err := websubsqlite.Open(ctx, "file:websub.db")
//	if err != nil {
//		return err
//	}
//	defer store.Close()
//
//	hub, err := websub.NewHub("https://example.com/hub", websub.WithStore(store))
//
// This backend suits single binary and embedded deployments. SQLite takes
// one writer at a time, so a hub with heavy subscription churn will find
// that a bottleneck well before anything else; use postgres there.
//
// [modernc.org/sqlite]: https://pkg.go.dev/modernc.org/sqlite
package websubsqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	_ "modernc.org/sqlite"

	"github.com/Jazzmoon/websub"
)

// DefaultTable is the table subscriptions live in.
const DefaultTable = "websub_subscriptions"

// Store is a [websub.SubscriptionStore] backed by SQLite.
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

// WithoutSchema skips creating the table and index. Use it when migrations
// are managed elsewhere. See [Schema] for the statements to run.
func WithoutSchema() Option {
	return func(c *config) { c.schema = false }
}

// Open opens the database at dsn and returns a store.
//
// Unless the dsn already sets them, Open turns on write-ahead logging and a
// busy timeout. Both are effectively required: SQLite takes one writer at a
// time, and a hub verifying several subscriptions at once will otherwise get
// SQLITE_BUSY rather than waiting its turn. WAL also stops readers blocking
// the writer, which matters because a hub reads on every publish.
//
// `:memory:` gives an in-memory database, which is useful in tests, though
// each connection in the pool gets its own; use `file::memory:?cache=shared`
// or a temporary file instead.
//
// The returned store owns the database and closes it on [Store.Close].
func Open(ctx context.Context, dsn string, opts ...Option) (*Store, error) {
	db, err := sql.Open("sqlite", withPragmas(dsn))
	if err != nil {
		return nil, fmt.Errorf("websub/sqlite: opening %s: %w", dsn, err)
	}

	store, err := New(ctx, db, opts...)
	if err != nil {
		db.Close()
		return nil, err
	}
	store.owned = true
	return store, nil
}

// defaultPragmas are applied by [Open] when the dsn does not set them.
// [New] cannot apply them, since the caller already opened the handle, so a
// caller using New should set the equivalents itself.
var defaultPragmas = []string{
	"journal_mode(WAL)",
	"busy_timeout(10000)",
	"synchronous(NORMAL)",
	"foreign_keys(ON)",
}

// withPragmas adds the pragmas above to a dsn, leaving alone any the caller
// already chose.
func withPragmas(dsn string) string {
	separator := "?"
	if strings.Contains(dsn, "?") {
		separator = "&"
	}

	var b strings.Builder
	b.WriteString(dsn)
	for _, pragma := range defaultPragmas {
		name, _, _ := strings.Cut(pragma, "(")
		if strings.Contains(dsn, "_pragma="+name) {
			continue
		}
		b.WriteString(separator)
		b.WriteString("_pragma=")
		b.WriteString(url.QueryEscape(pragma))
		separator = "&"
	}
	return b.String()
}

// New returns a store using an existing database handle, which it does not
// close.
//
// The handle is used as given. See [Open] for the pragmas this backend
// expects, in particular write-ahead logging and a busy timeout, which a
// caller opening their own handle has to set themselves.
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
			return nil, fmt.Errorf("websub/sqlite: creating schema: %w", err)
		}
	}
	return store, nil
}

// Close releases the database if this store opened it, and does nothing if
// the handle was supplied by the caller.
func (s *Store) Close() error {
	if !s.owned {
		return nil
	}
	return s.db.Close()
}

// Schema returns the statements this backend needs, for callers managing
// migrations themselves.
//
// Timestamps and durations are stored as integers rather than as SQLite's
// text dates, because a Go [time.Duration] is nanoseconds and a store must
// not quietly round what it was handed. The protocol only ever carries whole
// seconds, but nothing stops a caller setting a finer lease.
func Schema(table string) string {
	return fmt.Sprintf(`
CREATE TABLE IF NOT EXISTS %[1]s (
	topic      TEXT    NOT NULL,
	callback   TEXT    NOT NULL,
	hub        TEXT    NOT NULL DEFAULT '',
	secret     TEXT    NOT NULL DEFAULT '',
	lease_ns   INTEGER NOT NULL DEFAULT 0,
	expires_at INTEGER,
	state      INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (topic, callback)
);
CREATE INDEX IF NOT EXISTS %[1]s_expires_at ON %[1]s (expires_at);
`, table)
}

// Save writes sub, replacing any existing entry for the same topic and
// callback.
func (s *Store) Save(ctx context.Context, sub websub.Subscription) error {
	const query = `
INSERT INTO %[1]s (topic, callback, hub, secret, lease_ns, expires_at, state)
VALUES (?, ?, ?, ?, ?, ?, ?)
ON CONFLICT (topic, callback) DO UPDATE SET
	hub = excluded.hub,
	secret = excluded.secret,
	lease_ns = excluded.lease_ns,
	expires_at = excluded.expires_at,
	state = excluded.state`

	_, err := s.db.ExecContext(ctx, fmt.Sprintf(query, s.table),
		sub.Topic, sub.Callback, sub.Hub, sub.Secret,
		int64(sub.Lease), expiry(sub.ExpiresAt), int(sub.State))
	if err != nil {
		return fmt.Errorf("websub/sqlite: saving %s: %w", sub.Callback, err)
	}
	return nil
}

// Get returns the subscription for topic and callback, or an error matching
// [websub.ErrUnknownSubscription].
func (s *Store) Get(ctx context.Context, topic, callback string) (websub.Subscription, error) {
	const query = `
SELECT topic, callback, hub, secret, lease_ns, expires_at, state
FROM %[1]s WHERE topic = ? AND callback = ?`

	sub, err := scan(s.db.QueryRowContext(ctx, fmt.Sprintf(query, s.table), topic, callback))
	if errors.Is(err, sql.ErrNoRows) {
		return websub.Subscription{}, fmt.Errorf("websub/sqlite: %w: %s", websub.ErrUnknownSubscription, callback)
	}
	if err != nil {
		return websub.Subscription{}, fmt.Errorf("websub/sqlite: reading %s: %w", callback, err)
	}
	return sub, nil
}

// Delete removes the subscription for topic and callback. Removing one that
// does not exist is not an error.
func (s *Store) Delete(ctx context.Context, topic, callback string) error {
	query := fmt.Sprintf(`DELETE FROM %s WHERE topic = ? AND callback = ?`, s.table)
	if _, err := s.db.ExecContext(ctx, query, topic, callback); err != nil {
		return fmt.Errorf("websub/sqlite: deleting %s: %w", callback, err)
	}
	return nil
}

// ListByTopic returns every subscription for topic.
func (s *Store) ListByTopic(ctx context.Context, topic string) ([]websub.Subscription, error) {
	const query = `
SELECT topic, callback, hub, secret, lease_ns, expires_at, state
FROM %[1]s WHERE topic = ?`

	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(query, s.table), topic)
	if err != nil {
		return nil, fmt.Errorf("websub/sqlite: listing %s: %w", topic, err)
	}
	return collect(rows)
}

// Topics returns every topic with at least one subscription.
func (s *Store) Topics(ctx context.Context) ([]string, error) {
	query := fmt.Sprintf(`SELECT DISTINCT topic FROM %s`, s.table)

	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("websub/sqlite: listing topics: %w", err)
	}
	defer rows.Close()

	var topics []string
	for rows.Next() {
		var topic string
		if err := rows.Scan(&topic); err != nil {
			return nil, fmt.Errorf("websub/sqlite: listing topics: %w", err)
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
FROM %[1]s WHERE expires_at IS NOT NULL AND expires_at < ?`

	rows, err := s.db.QueryContext(ctx, fmt.Sprintf(query, s.table), before.UnixNano())
	if err != nil {
		return nil, fmt.Errorf("websub/sqlite: listing expiring subscriptions: %w", err)
	}
	return collect(rows)
}

type scanner interface{ Scan(dest ...any) error }

func scan(row scanner) (websub.Subscription, error) {
	var (
		sub       websub.Subscription
		leaseNS   int64
		expiresAt sql.NullInt64
		state     int
	)
	err := row.Scan(&sub.Topic, &sub.Callback, &sub.Hub, &sub.Secret, &leaseNS, &expiresAt, &state)
	if err != nil {
		return websub.Subscription{}, err
	}

	sub.Lease = time.Duration(leaseNS)
	sub.State = websub.SubscriptionState(state)
	if expiresAt.Valid {
		sub.ExpiresAt = time.Unix(0, expiresAt.Int64)
	}
	return sub, nil
}

func collect(rows *sql.Rows) ([]websub.Subscription, error) {
	defer rows.Close()

	var subs []websub.Subscription
	for rows.Next() {
		sub, err := scan(rows)
		if err != nil {
			return nil, fmt.Errorf("websub/sqlite: reading row: %w", err)
		}
		subs = append(subs, sub)
	}
	return subs, rows.Err()
}

// expiry maps a zero time, meaning a permanent subscription, to NULL, so
// that ListExpiring can exclude it with an index friendly predicate rather
// than a sentinel value someone will one day compare against.
func expiry(t time.Time) sql.NullInt64 {
	if t.IsZero() {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: t.UnixNano(), Valid: true}
}

func validateIdentifier(name string) error {
	if name == "" {
		return errors.New("websub/sqlite: table name is empty")
	}
	for i, r := range name {
		alpha := r == '_' || (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')
		if alpha || (i > 0 && r >= '0' && r <= '9') {
			continue
		}
		return fmt.Errorf("websub/sqlite: table name %q is not a plain identifier", name)
	}
	return nil
}
