# Changelog

All notable changes to `github.com/Jazzmoon/websub/storage/storetest` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## Unreleased

- New cases: every state survives, a far-ahead `ListExpiring` lists everything
  with an expiry, deleting one callback keeps the others, an empty store, and
  awkward secrets.

## v1.0.1

Maintenance release. No code changes.

- Go toolchain 1.26.12
- Requires core v1.0.3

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
