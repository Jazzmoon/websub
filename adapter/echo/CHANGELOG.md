# Changelog

All notable changes to `github.com/Jazzmoon/websub/adapter/echo` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## v1.0.1

Security updates. No code changes.

- echo 4.16.6 (CVE-2026-118260, CVE-2026-118261, CVE-2026-118262,
  CVE-2026-118264, CVE-2026-118266, CVE-2026-118650, CVE-2026-118651,
  CVE-2026-118652, CVE-2026-118653, CVE-2026-118654, CVE-2026-118656,
  CVE-2026-118657)
- x/net 0.64.0 (GO-2026-7052)
- x/crypto 0.60.0
- Go toolchain 1.26.12
- Requires core v1.0.3
- `go` directive is now 1.26.0

If you use Echo's `Proxy` middleware, set `IPExtractor` too. Echo v4 still
passes a client's `X-Real-IP` through without it.

## v1.0.0

First release.

- `Handler`, wrapping a `websub.Subscriber`, `websub.Publisher` middleware,
  or `websub.Hub` for use as an `echo.HandlerFunc`. It is a direct call to
  `echo.WrapHandler`; there is no protocol logic in this module.
- The full `tests/conformance` suite, plus the passthrough suite
  (request body fidelity, repeated `Link` headers, query encoding, response
  status codes), replayed through this wrapper.
