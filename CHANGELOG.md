# Changelog

All notable changes to `github.com/Jazzmoon/websub` (the `core` module) are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

Each other module in this repository (`adapter/*`, `storage/*`,
`websubtest`) is tagged and released independently, and keeps its own
changelog once it ships.

## v1.1.0

Subscriber persistence.

### Added

- `WithStore` works on `NewSubscriber`, so subscriptions survive a restart,
  including ones that expired in the meantime.
- `WithRateLimit` caps requests per second to each hub.

### Changed

- A renewal the hub never verifies is now retried.
- `WithStore` returns both a `HubOption` and a `SubscriberOption`. Calling it
  is unchanged; code that stores the function in a variable typed to return
  `HubOption` needs that type updated.
- Minor releases may now add to the API.

### Fixed

- A hub's denial now ends an active subscription. It used to be ignored.
- A failed `Unsubscribe` no longer stops renewal.
- A subscription whose renewals are all refused now expires. It used to stay
  `active`.

## v1.0.3

No API or behaviour changes.

### Security

- Suggested toolchain raised from `go1.26.5` to `go1.26.12`, which carries
  Go standard library security fixes.

## v1.0.2

Documentation only; nothing in the module itself changed.

### Documentation

- README describes the adapters and storage backends that have since
  shipped, with real install and usage snippets in place of the earlier
  "on the way" placeholders.
- Added a Packages section linking every module's own pkg.go.dev page.

## v1.0.1

First release. Subscriber, publisher, and hub, all in one dependency-free
module.

### Subscriber

- Discovers a topic's hub and canonical URL from `Link` headers, HTML
  `<link>` elements, Atom, and RSS, in that priority order.
- `Subscribe` and `Await` split the handshake in two: `Subscribe` returns
  once the hub has accepted the request, `Await` resolves once the hub has
  verified it out of band.
- Automatic lease renewal, on by default, at 80% of the granted lease. A
  failed renewal is retried at the midpoint of the time remaining.
  `WithoutAutoRenew` turns it off, `WithRenewAt` changes when it fires.
- Verifies `X-Hub-Signature` on delivered content over SHA-1, SHA-256,
  SHA-384, and SHA-512. Content that fails verification is dropped and
  logged, not delivered to your handler.

### Publisher

- `Advertise` and `Middleware` attach the `Link` headers a topic needs to be
  discoverable.
- `Publish` supports both notification methods: a ping, where the hub
  fetches the topic itself, and posting the content directly.

### Hub

- Verifies intent before activating a subscription, clamps requested leases
  to configured bounds, and lets a subscriber re-subscribe to override its
  existing subscription rather than duplicating it.
- `AddValidator` for deciding which topics and subscribers this hub accepts,
  `AddSniffer` for observing published content, and `Hooks` for metrics.
- Retries failed deliveries with backoff and drops subscriptions whose
  lease has lapsed.
- `SubscriptionStore` is the interface a hub keeps its state behind, with an
  in-memory implementation built in. Pluggable backends are separate
  modules, released on their own schedule.

### Testing

`tests/conformance` is the spec suite itself, written so any adapter or
router can replay it against a wrapped handler.

### Security

- Signature verification is constant time and fuzzed.
- A verification challenge is echoed back with a safe media type, so a
  hub-supplied challenge cannot be reflected as markup.
- Content that fails signature verification is discarded rather than
  rejected with an error, so a hub cannot be made to retry it.
