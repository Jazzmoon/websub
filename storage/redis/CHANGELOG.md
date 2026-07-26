# Changelog

All notable changes to `github.com/Jazzmoon/websub/storage/redis` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## v1.0.0

First release.

- `Store`, a `websub.SubscriptionStore` backed by Redis: a hash per
  subscription, a set per topic for its callbacks, a sorted set scored by
  expiry so `ListExpiring` is a range query rather than a scan, and a set of
  topics for `Topics`.
- Redis key expiry is deliberately not used for leases. A hub has to see an
  expired subscription in order to remove it and report it, and a key that
  has already evaporated cannot be reported.
- `Open` and `New` constructors, `WithPrefix` for sharing a Redis instance
  with an application's own keys.
- Validated against the shared suite in `storage/storetest`, run against a
  real Redis server via testcontainers.
