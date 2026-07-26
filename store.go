package websub

import (
	"context"
	"maps"
	"slices"
	"sync"
	"time"
)

// SubscriptionStore holds subscription state for a [Hub], and for a
// [Subscriber] that needs its subscriptions to survive a restart.
//
// Implementations must be safe for concurrent use. A hub calls Save on every
// verified subscription and ListByTopic on every publish, so ListByTopic is
// the method worth indexing for.
//
// Backends in storage/* implement this interface. To write your own, run it
// against the shared suite in storage/storetest.
type SubscriptionStore interface {
	// Save writes sub, replacing any existing entry with the same topic and
	// callback. Re-subscribing to an active subscription is legal in both
	// specs and lands here as an update, not an error.
	Save(ctx context.Context, sub Subscription) error

	// Get returns the subscription for topic and callback. It returns an
	// error wrapping [ErrUnknownSubscription] if there is none.
	Get(ctx context.Context, topic, callback string) (Subscription, error)

	// Delete removes the subscription for topic and callback. Deleting one
	// that does not exist is not an error, since unsubscribe is idempotent.
	Delete(ctx context.Context, topic, callback string) error

	// ListByTopic returns every subscription for topic, in no particular
	// order.
	ListByTopic(ctx context.Context, topic string) ([]Subscription, error)

	// Topics returns every topic with at least one subscription, in no
	// particular order.
	Topics(ctx context.Context) ([]string, error)

	// ListExpiring returns every subscription whose lease elapses before
	// the given time, in no particular order. Permanent subscriptions are
	// never returned. Hubs use it to sweep dead subscriptions; subscribers
	// use it to renew leases ahead of expiry.
	ListExpiring(ctx context.Context, before time.Time) ([]Subscription, error)
}

// NewMemoryStore returns an in-memory [SubscriptionStore]. It is the default
// for [NewHub] and is intended for development, tests, and single-process
// hubs that can afford to lose state on restart.
func NewMemoryStore() SubscriptionStore {
	return &memStore{subs: make(map[string]map[string]Subscription)}
}

type memStore struct {
	mu   sync.RWMutex
	subs map[string]map[string]Subscription // topic -> callback -> sub
}

func (m *memStore) Save(_ context.Context, sub Subscription) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	byCallback, ok := m.subs[sub.Topic]
	if !ok {
		byCallback = make(map[string]Subscription)
		m.subs[sub.Topic] = byCallback
	}
	byCallback[sub.Callback] = sub
	return nil
}

func (m *memStore) Get(_ context.Context, topic, callback string) (Subscription, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	sub, ok := m.subs[topic][callback]
	if !ok {
		return Subscription{}, ErrUnknownSubscription
	}
	return sub, nil
}

func (m *memStore) Delete(_ context.Context, topic, callback string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	byCallback, ok := m.subs[topic]
	if !ok {
		return nil
	}
	delete(byCallback, callback)
	if len(byCallback) == 0 {
		delete(m.subs, topic)
	}
	return nil
}

func (m *memStore) ListByTopic(_ context.Context, topic string) ([]Subscription, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Collect(maps.Values(m.subs[topic])), nil
}

func (m *memStore) Topics(_ context.Context) ([]string, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return slices.Collect(maps.Keys(m.subs)), nil
}

func (m *memStore) ListExpiring(_ context.Context, before time.Time) ([]Subscription, error) {
	m.mu.RLock()
	defer m.mu.RUnlock()
	var out []Subscription
	for _, byCallback := range m.subs {
		for _, sub := range byCallback {
			if !sub.ExpiresAt.IsZero() && sub.ExpiresAt.Before(before) {
				out = append(out, sub)
			}
		}
	}
	return out, nil
}
