# Changelog

All notable changes to `github.com/Jazzmoon/websub/storage/sqlite` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## v1.0.1

No API or behaviour changes.

### Security

- Suggested toolchain raised from `go1.26.5` to `go1.26.12`, which carries
  Go standard library security fixes.

### Changed

- Requires `github.com/Jazzmoon/websub` v1.0.3.

## v1.0.0

First release.

- `Store`, a `websub.SubscriptionStore` backed by SQLite through
  [modernc.org/sqlite](https://pkg.go.dev/modernc.org/sqlite), a pure Go
  driver, so builds with `CGO_ENABLED=0` work.
- `Open` enables write-ahead logging and a busy timeout by default. SQLite
  takes one writer at a time, and a hub verifying several subscriptions at
  once would otherwise get `SQLITE_BUSY` rather than waiting its turn.
- `New` for an existing `*sql.DB` handle, `WithTable` for sharing a database
  with an application's own tables, `WithoutSchema` for callers managing
  migrations themselves.
- Validated against the shared suite in `storage/storetest`.
