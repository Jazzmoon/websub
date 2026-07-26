# Changelog

All notable changes to `github.com/Jazzmoon/websub/storage/postgres` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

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
