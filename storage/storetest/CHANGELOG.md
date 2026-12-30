# Changelog

All notable changes to `github.com/Jazzmoon/websub/storage/storetest` are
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

- `Run`, the conformance suite every `websub.SubscriptionStore`
  implementation must pass: save, get, and delete round trips, `Save`
  overriding rather than duplicating on re-subscribe, `ListExpiring`
  boundary conditions (exactly at, just before, and just after expiry,
  permanent subscriptions never returned), topics and callbacks that
  contain query strings, fragments, and quotes, and concurrent access under
  `-race`.
- Every fixture in the suite is independent of this module's own callers;
  the suite exists specifically so a backend cannot pass by accident.
