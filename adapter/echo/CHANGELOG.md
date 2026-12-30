# Changelog

All notable changes to `github.com/Jazzmoon/websub/adapter/echo` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## v1.0.1

No API or behaviour changes.

### Security

- `github.com/labstack/echo/v4` 4.15.4 to 4.16.6. If you use Echo's `Proxy`
  middleware, also set `Echo#IPExtractor`: v4 otherwise still forwards a
  client-supplied `X-Real-IP`.
- `golang.org/x/net` to 0.64.0 and `golang.org/x/crypto` to 0.60.0 (includes the fix for
  GO-2026-7052).
- Suggested toolchain raised from `go1.26.5` to `go1.26.12`, which carries
  Go standard library security fixes.

Advisories fixed:

- `github.com/labstack/echo/v4`: CVE-2026-118260, CVE-2026-118261,
  CVE-2026-118262, CVE-2026-118264, CVE-2026-118266, CVE-2026-118650,
  CVE-2026-118651, CVE-2026-118652, CVE-2026-118653, CVE-2026-118654,
  CVE-2026-118656, CVE-2026-118657

### Changed

- Requires `github.com/Jazzmoon/websub` v1.0.3.
- The `go` directive is now `1.26.0` (was `1.26`), as the updated
  dependencies require.

## v1.0.0

First release.

- `Handler`, wrapping a `websub.Subscriber`, `websub.Publisher` middleware,
  or `websub.Hub` for use as an `echo.HandlerFunc`. It is a direct call to
  `echo.WrapHandler`; there is no protocol logic in this module.
- The full `tests/conformance` suite, plus the passthrough suite
  (request body fidelity, repeated `Link` headers, query encoding, response
  status codes), replayed through this wrapper.
