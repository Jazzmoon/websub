# Changelog

All notable changes to `github.com/Jazzmoon/websub/adapter/fiber` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## v1.0.1

No API or behaviour changes.

### Security

- `github.com/andybalholm/brotli` 1.2.1 to 1.2.7 (GO-2026-6888).
- `github.com/klauspost/compress` 1.18.6 to 1.20.2.
- Suggested toolchain raised from `go1.26.5` to `go1.26.12`, which carries
  Go standard library security fixes.

Advisories fixed:

- `github.com/klauspost/compress`: CVE-2026-116591, CVE-2026-63209

### Changed

- Requires `github.com/Jazzmoon/websub` v1.0.3.

## v1.0.0

First release.

- `Handler`, wrapping a `websub.Subscriber`, `websub.Publisher` middleware,
  or `websub.Hub` for use as a `fiber.Handler`, built on
  `adaptor.HTTPHandler`.
- Repeated request headers are restored before the wrapped handler sees
  them. Fiber's net/http bridge collapses a header sent more than once (for
  example the two `Link` headers on a content distribution request) down to
  the last value; this module reads the underlying fasthttp request and
  puts the rest back.
- The full `tests/conformance` suite, plus the passthrough suite, run
  against a real fiber server on a real listener rather than through
  fiber's own net/http bridge, since testing through the bridge both hides
  losses a deployed app would not have and introduces ones it would.
