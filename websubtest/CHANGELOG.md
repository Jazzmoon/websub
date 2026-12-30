# Changelog

All notable changes to `github.com/Jazzmoon/websub/websubtest` are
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

- `NewHub`, an in-process `websub.Hub` on a local listener, for testing a
  subscriber end to end without touching the network. It speaks the actual
  protocol (discovery, verification of intent, signed content distribution)
  rather than returning canned responses.
- `NewPublisher` and `NewPublisherAt`, a topic that advertises a hub and
  serves content a test can update with `SetContent`.
- `FakeHub.Publish`, `FakeHub.Settle`, and `FakeHub.Subscriptions` for
  driving and asserting on the hub side of a test; `WithMode`,
  `WithHubOptions`, and `DenyAll` for configuring it.
