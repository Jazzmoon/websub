// Package websubredis stores hub subscriptions in Redis.
//
//	store, err := websubredis.Open(ctx, "redis://localhost:6379/0")
//	if err != nil {
//		return err
//	}
//	defer store.Close()
//
//	hub, err := websub.NewHub("https://example.com/hub", websub.WithStore(store))
//
// This backend suits a hub whose subscription state is worth keeping across
// a restart but is not worth a relational database, and one running several
// instances behind a load balancer. Use postgres where the subscription
// history itself matters.
//
// # Key layout
//
// Each subscription is a hash. A set per topic holds its callbacks, so a
// publish is one SMEMBERS and a pipelined read rather than a scan. A sorted
// set scored by expiry makes the sweep for dead leases a range query. A set
// of topics backs Topics.
//
// Redis key expiry is deliberately not used for leases. A hub has to see an
// expired subscription in order to remove it and report it, and a key that
// has already evaporated cannot be reported.
package websubredis

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/Jazzmoon/websub"
)

// DefaultPrefix is prepended to every key this package writes.
const DefaultPrefix = "websub"

// separator joins a topic and a callback into one key. A NUL byte cannot
// appear in either, which a byte that can, such as a colon, could.
const separator = "\x00"

// Store is a [websub.SubscriptionStore] backed by Redis.
type Store struct {
	client redis.UniversalClient
	prefix string
	owned  bool
}

// Option configures a [Store].
type Option func(*config)

type config struct{ prefix string }

// WithPrefix sets the key prefix, which defaults to [DefaultPrefix]. Use it
// to share a Redis instance with an application's own keys, or to isolate
// tests from each other.
func WithPrefix(prefix string) Option {
	return func(c *config) { c.prefix = prefix }
}

// Open connects using a Redis URL and returns a store that owns the client.
func Open(ctx context.Context, url string, opts ...Option) (*Store, error) {
	options, err := redis.ParseURL(url)
	if err != nil {
		return nil, fmt.Errorf("websub/redis: parsing URL: %w", err)
	}

	client := redis.NewClient(options)
	if err := client.Ping(ctx).Err(); err != nil {
		client.Close()
		return nil, fmt.Errorf("websub/redis: connecting: %w", err)
	}

	store, err := New(client, opts...)
	if err != nil {
		client.Close()
		return nil, err
	}
	store.owned = true
	return store, nil
}

// New returns a store using an existing client, which it does not close.
func New(client redis.UniversalClient, opts ...Option) (*Store, error) {
	cfg := config{prefix: DefaultPrefix}
	for _, opt := range opts {
		opt(&cfg)
	}
	if cfg.prefix == "" {
		return nil, errors.New("websub/redis: key prefix is empty")
	}
	return &Store{client: client, prefix: cfg.prefix}, nil
}

// Close releases the client if this store opened it, and does nothing if the
// client was supplied by the caller.
func (s *Store) Close() error {
	if !s.owned {
		return nil
	}
	return s.client.Close()
}

func (s *Store) subKey(topic, callback string) string {
	return s.prefix + ":sub:" + topic + separator + callback
}

func (s *Store) topicKey(topic string) string { return s.prefix + ":topic:" + topic }
func (s *Store) topicsKey() string            { return s.prefix + ":topics" }
func (s *Store) expiryKey() string            { return s.prefix + ":expiry" }

func member(topic, callback string) string { return topic + separator + callback }

// Save writes sub, replacing any existing entry for the same topic and
// callback.
//
// The hash, the topic's callback set, the topic set, and the expiry index
// are updated in one transaction, so a concurrent publish never sees a
// callback listed for a topic whose subscription has not been written.
func (s *Store) Save(ctx context.Context, sub websub.Subscription) error {
	fields := map[string]any{
		"hub":      sub.Hub,
		"secret":   sub.Secret,
		"lease_ns": strconv.FormatInt(int64(sub.Lease), 10),
		"state":    strconv.Itoa(int(sub.State)),
	}
	if sub.ExpiresAt.IsZero() {
		fields["expires_at"] = ""
	} else {
		fields["expires_at"] = strconv.FormatInt(sub.ExpiresAt.UnixNano(), 10)
	}

	tx := s.client.TxPipeline()
	tx.HSet(ctx, s.subKey(sub.Topic, sub.Callback), fields)
	tx.SAdd(ctx, s.topicKey(sub.Topic), sub.Callback)
	tx.SAdd(ctx, s.topicsKey(), sub.Topic)

	if sub.ExpiresAt.IsZero() {
		// A permanent subscription must not sit in the expiry index, or the
		// sweep would eventually collect it.
		tx.ZRem(ctx, s.expiryKey(), member(sub.Topic, sub.Callback))
	} else {
		tx.ZAdd(ctx, s.expiryKey(), redis.Z{
			Score:  float64(sub.ExpiresAt.UnixNano()),
			Member: member(sub.Topic, sub.Callback),
		})
	}

	if _, err := tx.Exec(ctx); err != nil {
		return fmt.Errorf("websub/redis: saving %s: %w", sub.Callback, err)
	}
	return nil
}

// deleteScript removes a subscription and, if that was the topic's last one,
// the topic itself. Emptiness has to be checked in the same atomic step as
// the removal, or two concurrent deletes can both see a non-empty set and
// leave the topic behind forever.
var deleteScript = redis.NewScript(`
redis.call('DEL', KEYS[1])
redis.call('SREM', KEYS[2], ARGV[1])
redis.call('ZREM', KEYS[4], ARGV[2])
if redis.call('SCARD', KEYS[2]) == 0 then
	redis.call('SREM', KEYS[3], ARGV[3])
end
return 1
`)

// Delete removes the subscription for topic and callback. Removing one that
// does not exist is not an error.
func (s *Store) Delete(ctx context.Context, topic, callback string) error {
	keys := []string{s.subKey(topic, callback), s.topicKey(topic), s.topicsKey(), s.expiryKey()}
	args := []any{callback, member(topic, callback), topic}

	if err := deleteScript.Run(ctx, s.client, keys, args...).Err(); err != nil {
		return fmt.Errorf("websub/redis: deleting %s: %w", callback, err)
	}
	return nil
}

// Get returns the subscription for topic and callback, or an error matching
// [websub.ErrUnknownSubscription].
func (s *Store) Get(ctx context.Context, topic, callback string) (websub.Subscription, error) {
	fields, err := s.client.HGetAll(ctx, s.subKey(topic, callback)).Result()
	if err != nil {
		return websub.Subscription{}, fmt.Errorf("websub/redis: reading %s: %w", callback, err)
	}
	if len(fields) == 0 {
		return websub.Subscription{}, fmt.Errorf("websub/redis: %w: %s", websub.ErrUnknownSubscription, callback)
	}
	return decode(topic, callback, fields), nil
}

// ListByTopic returns every subscription for topic.
func (s *Store) ListByTopic(ctx context.Context, topic string) ([]websub.Subscription, error) {
	callbacks, err := s.client.SMembers(ctx, s.topicKey(topic)).Result()
	if err != nil {
		return nil, fmt.Errorf("websub/redis: listing %s: %w", topic, err)
	}
	if len(callbacks) == 0 {
		return nil, nil
	}

	// One round trip for the whole topic rather than one per subscriber,
	// because a hub does this on every publish.
	pipe := s.client.Pipeline()
	results := make([]*redis.MapStringStringCmd, len(callbacks))
	for i, callback := range callbacks {
		results[i] = pipe.HGetAll(ctx, s.subKey(topic, callback))
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("websub/redis: listing %s: %w", topic, err)
	}

	subs := make([]websub.Subscription, 0, len(callbacks))
	for i, result := range results {
		fields, err := result.Result()
		if err != nil || len(fields) == 0 {
			// Deleted between the SMEMBERS and the read. Not an error; the
			// subscription is genuinely gone.
			continue
		}
		subs = append(subs, decode(topic, callbacks[i], fields))
	}
	return subs, nil
}

// Topics returns every topic with at least one subscription.
func (s *Store) Topics(ctx context.Context) ([]string, error) {
	topics, err := s.client.SMembers(ctx, s.topicsKey()).Result()
	if err != nil {
		return nil, fmt.Errorf("websub/redis: listing topics: %w", err)
	}
	return topics, nil
}

// ListExpiring returns every subscription whose lease elapses strictly
// before the given time. Permanent subscriptions are never returned, because
// they are not in the expiry index at all.
func (s *Store) ListExpiring(ctx context.Context, before time.Time) ([]websub.Subscription, error) {
	// An exclusive upper bound, so a subscription expiring exactly at the
	// boundary is not yet due.
	members, err := s.client.ZRangeByScore(ctx, s.expiryKey(), &redis.ZRangeBy{
		Min: "-inf",
		Max: "(" + strconv.FormatInt(before.UnixNano(), 10),
	}).Result()
	if err != nil {
		return nil, fmt.Errorf("websub/redis: listing expiring subscriptions: %w", err)
	}
	if len(members) == 0 {
		return nil, nil
	}

	pipe := s.client.Pipeline()
	type pending struct {
		topic, callback string
		result          *redis.MapStringStringCmd
	}
	lookups := make([]pending, 0, len(members))
	for _, m := range members {
		topic, callback, ok := strings.Cut(m, separator)
		if !ok {
			continue
		}
		lookups = append(lookups, pending{topic, callback, pipe.HGetAll(ctx, s.subKey(topic, callback))})
	}
	if _, err := pipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, fmt.Errorf("websub/redis: listing expiring subscriptions: %w", err)
	}

	subs := make([]websub.Subscription, 0, len(lookups))
	for _, lookup := range lookups {
		fields, err := lookup.result.Result()
		if err != nil || len(fields) == 0 {
			continue
		}
		subs = append(subs, decode(lookup.topic, lookup.callback, fields))
	}
	return subs, nil
}

func decode(topic, callback string, fields map[string]string) websub.Subscription {
	sub := websub.Subscription{
		Topic:    topic,
		Callback: callback,
		Hub:      fields["hub"],
		Secret:   fields["secret"],
	}
	if ns, err := strconv.ParseInt(fields["lease_ns"], 10, 64); err == nil {
		sub.Lease = time.Duration(ns)
	}
	if state, err := strconv.Atoi(fields["state"]); err == nil {
		sub.State = websub.SubscriptionState(state)
	}
	if ns, err := strconv.ParseInt(fields["expires_at"], 10, 64); err == nil {
		sub.ExpiresAt = time.Unix(0, ns)
	}
	return sub
}
