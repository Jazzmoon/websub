# Changelog

All notable changes to `github.com/Jazzmoon/websub/adapter/echo` are
documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this module
uses [semantic versioning](https://semver.org/spec/v2.0.0.html).

## v1.0.0

First release.

- `Handler`, wrapping a `websub.Subscriber`, `websub.Publisher` middleware,
  or `websub.Hub` for use as an `echo.HandlerFunc`. It is a direct call to
  `echo.WrapHandler`; there is no protocol logic in this module.
- The full `tests/conformance` suite, plus the passthrough suite
  (request body fidelity, repeated `Link` headers, query encoding, response
  status codes), replayed through this wrapper.
