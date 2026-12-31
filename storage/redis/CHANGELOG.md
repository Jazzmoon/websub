# Changelog

All notable changes to `github.com/Jazzmoon/websub/storage/redis` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## v1.0.1

Security updates. No code changes.

- compress 1.20.2 (CVE-2026-116591, CVE-2026-63209)
- x/crypto 0.52.0 (CVE-2026-39827, CVE-2026-39828, CVE-2026-39829,
  CVE-2026-39830, CVE-2026-39831, CVE-2026-39832, CVE-2026-39833,
  CVE-2026-39834, CVE-2026-39835, CVE-2026-42508, CVE-2026-46595,
  CVE-2026-46597, CVE-2026-46598)
- otel 1.47.0 (CVE-2026-128085)
- moby/go-archive 0.3.0 (CVE-2026-17106)
- moby/sys/user 0.4.1 (CVE-2026-61801)
- Go toolchain 1.26.12
- Requires core v1.0.3
- `go` directive is now 1.26.0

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
