---
title: Writing a storage backend
weight: 7
---

# Writing a storage backend

A hub keeps subscription state behind `SubscriptionStore`. The default is in
memory, which is right for development and single process hubs and wrong for
anything that has to survive a restart.

```go
type SubscriptionStore interface {
	Save(ctx context.Context, sub Subscription) error
	Get(ctx context.Context, topic, callback string) (Subscription, error)
	Delete(ctx context.Context, topic, callback string) error
	ListByTopic(ctx context.Context, topic string) ([]Subscription, error)
	Topics(ctx context.Context) ([]string, error)
	ListExpiring(ctx context.Context, before time.Time) ([]Subscription, error)
}
```

Switching is one line:

```go
hub, err := websub.NewHub("https://example.com/hub", websub.WithStore(store))
```

## Subscribers

`WithStore` also applies to `NewSubscriber`:

```go
sub, err := websub.NewSubscriber("https://example.com/websub/", websub.WithStore(store))
```

A subscriber saves each subscription before asking the hub for it, updates it
as the hub verifies or denies it, and deletes it once it has ended. On startup
it loads what was saved, resumes any handshake left waiting, and schedules
renewals by each lease's real expiry. Denied, unsubscribed, and forgotten
subscriptions are deleted, so `Subscriptions` does not list them after a
restart.

A live subscription is loaded without contacting its hub. These are sent in the
background: renewals already due, leases that ran out, requests still waiting
for verification, and unsubscribes that were not confirmed. A subscription
being unsubscribed takes no more content. With `WithoutAutoRenew`, a request
whose lease has already passed loads as expired instead.

`Close` waits for this background work, so close the subscriber before the
store.

Only the granted lease is saved, so after a restart renewals ask for that
rather than what was first requested. Under `ModeWebSub` it is a
single `ListExpiring` query. `ModePuSH04` allows permanent subscriptions, which
that query never returns, so it also reads each topic.

A lease that ran out while nothing was running is asked for again, with the
same callback and secret. The record stays until the hub denies it or you
unsubscribe or `Forget` it, however long the hub is unreachable. Content
published in the meantime is not recovered. With `WithoutAutoRenew` nothing is
asked for: the subscription loads as expired.

### Rate limits

Hubs limit how fast they accept requests. Set the limit, per hub, with
`WithRateLimit`:

```go
sub, err := websub.NewSubscriber(callback, websub.WithStore(store), websub.WithRateLimit(10))
```

It covers subscribing, renewing, and unsubscribing, and a `Retry-After` on a
429 or 503 is honoured. A backlog takes as long as the limit implies: 10,000
subscriptions at 10 a second is about 17 minutes.

- **Keep the callback URL stable.** Only records whose callback sits under it
  are loaded.
- **Do not share a store with a hub.** Both key records on `(topic, callback)`.
  Use a separate database, table (`WithTable`), or key prefix (`WithPrefix`).
- **Run one instance per store.** Records are read only at startup, so a second
  instance does not learn of subscriptions the first one makes.
- **The store holds secrets.** Protect it accordingly.
- **A request the hub never answers** stays saved and is retried, at most hourly
  once it has backed off, until you call `Forget`.

## The contract

A subscription is identified by the pair `(topic, callback)`. Nothing else
is a key, and the pair is not unique on either half alone: one subscriber
may hold subscriptions to many topics, and one topic may have many
subscribers.

- **`Save` replaces.** Re-subscribing to an active subscription is legal in
  both specifications and must override the previous state rather than
  creating a second row or failing.
- **`Delete` is idempotent.** Unsubscribing something that is not there is
  not an error, because unsubscribe is itself idempotent and a hub may
  retry.
- **`Get` reports a missing subscription** with an error wrapping
  `websub.ErrUnknownSubscription`, not a zero value and a nil error.
- **`ListExpiring` is strictly before.** A subscription expiring exactly at
  the given time is not returned. A permanent subscription, meaning one with
  a zero `ExpiresAt`, is never returned.
- **Everything is safe for concurrent use.** A hub calls `ListByTopic` on
  every publish and `Save` on every verified subscription, concurrently.

`ListByTopic` is the hot path and is the method worth indexing for.

## Proving it correct

Your tests must run the shared suite. It is not a smoke test; it covers the
boundary conditions above, which are the ones that are easy to get subtly
wrong and hard to notice in production.

```go
package tests

import (
	"testing"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/storage/storetest"
)

func TestStore(t *testing.T) {
	storetest.Run(t, func(t *testing.T) websub.SubscriptionStore {
		return newStoreForTest(t)
	})
}
```

Run it under `-race`. The suite includes concurrent access on purpose.

## Testing against the real thing

Backends in this repo test against a real server, not a fake, using
[testcontainers](https://golang.testcontainers.org/). A fake redis or an
in-memory stand-in for postgres will not tell you whether your query plan is
sane, whether your schema survives a concurrent upsert, or whether your
expiry range query does what you think.

This means Docker has to be available to run a backend's tests. It is not
needed to work on `core`, or on anything else in the repo.

```sh
cd storage/postgres && go test ./... -race
```

## Notes per backend

- **redis.** A hash per subscription plus a sorted set keyed by expiry, so
  `ListExpiring` is a range query rather than a scan. Redis TTLs are
  deliberately not used for lease expiry: a hub needs to see an expired
  subscription in order to remove it and report it, and a key that has
  already evaporated cannot be reported.
- **postgres.** Plain SQL migrations, no ORM. Indexes on `(topic)` and
  `(expires_at)`. `Save` is an upsert on the `(topic, callback)` primary
  key.
- **sqlite.** The same schema as postgres wherever the dialects allow, so
  there is one mental model rather than two. Uses a pure Go driver, so it
  cross compiles and needs no C toolchain. It is meant for single binary and
  embedded deployments, not high concurrency hubs, where its single writer
  will be the bottleneck.

## Checklist

1. New module under `storage/<name>/` with its own `go.mod`.
2. Implement `websub.SubscriptionStore`.
3. Call `storetest.Run` from your tests, under `-race`.
4. Add the module to `go.work`. CI reads its module list from there.
5. Document any setup, such as required migrations, in the module's own
   README.
6. Add it to the storage section of the root README.
