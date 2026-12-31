# Changelog

All notable changes to `github.com/Jazzmoon/websub/storage/postgres` are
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

- `Store`, a `websub.SubscriptionStore` backed by PostgreSQL through the
  `pgx` stdlib driver. Plain SQL migrations in `migrations/`, no ORM.
- `Open` and `New` constructors, `WithTable` for sharing a database with an
  application's own tables, `WithoutSchema` for deployments that manage
  migrations themselves.
- `migrations/0001_init.sql` is kept identical to what `Schema` generates; a
  test asserts it, so the two cannot drift apart.
- Validated against the shared suite in `storage/storetest`, run against a
  real PostgreSQL server via testcontainers.
