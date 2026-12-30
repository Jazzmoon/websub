# Changelog

All notable changes to `github.com/Jazzmoon/websub/adapter/gin` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## v1.0.1

No API or behaviour changes.

### Security

- `github.com/quic-go/quic-go` 0.59.0 to 0.59.1.
- `golang.org/x/net` to 0.64.0 and `golang.org/x/crypto` to 0.60.0 (includes the fix for
  GO-2026-7052).
- Suggested toolchain raised from `go1.26.5` to `go1.26.12`, which carries
  Go standard library security fixes.

Advisories fixed:

- `github.com/quic-go/quic-go`: CVE-2026-40898
- `golang.org/x/crypto`: CVE-2026-39827, CVE-2026-39828, CVE-2026-39829,
  CVE-2026-39830, CVE-2026-39831, CVE-2026-39832, CVE-2026-39833,
  CVE-2026-39834, CVE-2026-39835, CVE-2026-42508, CVE-2026-46595,
  CVE-2026-46597, CVE-2026-46598
- `golang.org/x/net`: CVE-2026-25680

### Changed

- Requires `github.com/Jazzmoon/websub` v1.0.3.
- The `go` directive is now `1.26.0` (was `1.26`), as the updated
  dependencies require.

## v1.0.0

First release.

- `Handler`, wrapping a `websub.Subscriber`, `websub.Publisher` middleware,
  or `websub.Hub` for use as a `gin.HandlerFunc`. It is a direct call to
  `gin.WrapH`; there is no protocol logic in this module.
- The full `tests/conformance` suite, plus the passthrough suite
  (request body fidelity, repeated `Link` headers, query encoding, response
  status codes), replayed through this wrapper.
