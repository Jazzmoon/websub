# Contributing to websub

Thanks for considering contributing. This project implements a real protocol
spec (WebSub and PubSubHubbub 0.4), so correctness and clarity matter more
than cleverness.

Before changing anything structural, read [docs/design.md](../docs/design.md).
It records the decisions that could reasonably have gone the other way, and
why they went this way. If you are about to propose changing one, that is
the argument you are arguing against, and it may well be wrong.

## Project layout

This is a multi-module repo tied together with `go.work`:

```
(repo root)      github.com/Jazzmoon/websub                  the protocol implementation, no third party deps
tests/                                                       black box test suite for the root module
tests/<area>/                                                hub, subscriber, discovery, and so on, one package each
tests/internal/                                              fakes shared between them
tests/conformance/                                           the spec suite, importable by adapters and third parties
adapter/gin      github.com/Jazzmoon/websub/adapter/gin
adapter/echo     github.com/Jazzmoon/websub/adapter/echo
adapter/fiber    github.com/Jazzmoon/websub/adapter/fiber
storage/redis    github.com/Jazzmoon/websub/storage/redis
storage/postgres github.com/Jazzmoon/websub/storage/postgres
storage/sqlite   github.com/Jazzmoon/websub/storage/sqlite
storage/storetest                                            shared conformance suite for SubscriptionStore backends
websubtest/      github.com/Jazzmoon/websub/websubtest        in-process fake hub for consumers' tests
examples/                                                    runnable programs, one per role and per router
```

The protocol implementation sits at the repo root rather than in its own
subdirectory, because `go.mod` has to physically live wherever its declared
module path implies, and `github.com/Jazzmoon/websub` is the bare repo
path. Every other module here is the more familiar shape, where the
subdirectory name matches the path suffix.

chi and gorilla/mux do not get adapter modules. Both accept `http.Handler`
natively, so there is nothing to wrap; see `examples/chi` and
`examples/gorilla`.

**The one rule that matters most:** the root module never imports a third
party dependency. If your change needs one, it belongs in `adapter/*` or
`storage/*` as its own module.

## Getting set up

Go 1.26 or newer. With `GOTOOLCHAIN=auto`, which is the default, the right
toolchain is fetched for you.

```sh
git clone --recurse-submodules https://github.com/Jazzmoon/websub
cd websub
go work sync
go test ./... -race
```

`go.work` is what makes an edit at the repo root show up immediately when
you run tests in `adapter/gin`.

A few things about the layout that will otherwise bite you:

- `go.work` is detected by any Go command run inside this repo, even for a
  module that isn't listed in its `use` directive. If you're working on a
  module not currently in `go.work` and see confusing "module found but
  does not contain package" errors, that's why; add the module to
  `go.work`'s `use` list or run with `GOWORK=off`.
- `docs/themes/hugo-book` is a git submodule, not part of the regular clone.
  If you cloned without `--recurse-submodules` and `docs/themes/hugo-book`
  is empty, run:

  ```sh
  git submodule update --init
  ```

## Tests

Tests live in a separate package per module, `tests` for the root one, and
exercise the exported API only. That is deliberate: it is the same surface
the adapters wrap, so a case written once can be replayed through an adapter
unchanged. It also means a test that needs an unexported detail is usually
pointing at a gap in the public API.

Coverage numbers need `-coverpkg` because of the split:

```sh
go test ./tests/... -race -coverpkg=./... -coverprofile=coverage.out
go tool cover -func=coverage.out
```

Signature verification has a fuzz target. Run it when you touch anything in
that path:

```sh
go test ./tests/signature -run '^$' -fuzz FuzzVerify -fuzztime 60s
```

If it finds a failure, commit the corpus entry it writes under
`tests/signature/testdata/fuzz/`.

## Before opening a PR

```sh
gofmt -l .        # should print nothing
go vet ./...      # from inside each module you touched
go test ./... -race -shuffle=on
```

## Adding a new framework adapter

1. New module under `adapter/<name>/`, its own `go.mod`.
2. Keep it mechanical. Translate the framework's handler type to and from
   `http.Handler`, do not reimplement any protocol logic.
3. Add the module to `go.work`. CI reads its module list from there, so
   nothing else needs updating for the new module to be tested.
4. Replay the core test cases through the wrapped handler. This is the part
   most likely to catch a real bug, especially for anything not built on
   `net/http`, such as fasthttp based frameworks.
5. Add a doc comment example and a row in the README's router table.

## Adding a new storage backend

1. New module under `storage/<name>/`, its own `go.mod`.
2. Implement `websub.SubscriptionStore`.
3. Your tests must call `storetest.Run(t, newStore)` from
   `storage/storetest`, the shared suite every backend must pass: save,
   get, and delete round trips, `ListExpiring` boundary conditions, and
   concurrent access under `-race`.
4. Document any backend specific setup, such as required Postgres
   migrations, in that module's own README.

## Working on the docs site

The docs at [websub.jazzmoon.ca](https://websub.jazzmoon.ca) are built from
`docs/*.md` with [Hugo](https://gohugo.io) and the
[hugo-book](https://github.com/alex-shpak/hugo-book) theme. The same
markdown files are what renders on GitHub when you browse `docs/` directly,
so a change to one is a change to both; there is no separate content tree
to keep in sync.

You need the **extended** Hugo binary. The theme's stylesheet is SCSS, which
the non-extended build cannot compile, and it will fail with a "you need the
extended version" error if you use the wrong one:

```sh
# download a prebuilt binary, or:
go install github.com/gohugoio/hugo@latest   # NOT extended, will not work here
```

Get the extended build from the
[Hugo releases page](https://github.com/gohugoio/hugo/releases) instead
(the asset named `hugo_extended_<version>_<os>-<arch>`), or via your package
manager if it distinguishes the two (Homebrew's `hugo` formula is extended
by default; many Linux distro packages are not, check first).

Once you have it and the theme submodule is checked out:

```sh
cd docs
hugo server
```

This serves the site at `http://localhost:1313/` and rebuilds on save.

Two things that will cost you time if you skip them:

- **Do not build with `--minify` locally.** It strips the inline `<script>`
  tag the mermaid render hook injects, silently turning every diagram into a
  plain text block instead of an error you'd notice. `hugo server` never
  minifies, so this only bites if you run a one-off `hugo --minify` to check
  a production-like build. The Docker build does not use it either, for the
  same reason.
- **New top-level `.md` files need no extra wiring.** The content mount in
  `docs/hugo.toml` picks up every `*.md` file directly under `docs/`
  automatically. They do need front matter for a title and a sidebar
  position, though:

  ```markdown
  ---
  title: Your Page Title
  weight: 9
  ---
  ```

  `weight` controls sidebar order; pick the next unused number.

### Publishing

Pushing to `main` with changes under `docs/` triggers
`.github/workflows/docs.yml`, which builds the site and pushes a Docker
image (nginx serving the built output) to
`ghcr.io/jazzmoon/websub-docs:latest`, plus a tag for the commit SHA. There
is no GitHub Pages deployment: the image is meant to be pulled and run
behind your own reverse proxy.

```sh
docker pull ghcr.io/jazzmoon/websub-docs:latest
docker run --rm -p 8080:80 ghcr.io/jazzmoon/websub-docs:latest
```

To build the same image locally instead of waiting on CI:

```sh
git submodule update --init   # if you haven't already
docker build -f docs/Dockerfile -t websub-docs .
docker run --rm -p 8080:80 websub-docs
```

## Code style

- Every exported symbol gets a doc comment. No exceptions. This is the main
  thing separating this package from the mostly undocumented alternatives.
- Comment what is not obvious from the code. A comment that restates the
  line below it is noise; one that explains why the spec demands something
  is not.
- Functional options for anything configurable, no large config structs
  passed positionally.
- `context.Context` on anything that does I/O.
- Sentinel errors in `errors.go` for anything a caller might reasonably
  want to match with `errors.Is`.
- If a spec section justifies an implementation choice, link it in a comment
  next to the code.

## Commit messages

Conventional commit prefixes are appreciated but not enforced: `fix:`,
`feat:`, `docs:`, `test:`, `refactor:`. Squash merge is used here, so your
commit history within a PR does not need to be pristine. The PR title
becomes the commit message.

## Spec conformance changes

If you are fixing a conformance gap, link the exact spec section in both the
PR description and a code comment next to the fix. See the "Spec conformance
gap" issue template for the format.

## Reporting security issues

Please do not open a public issue for anything involving signature
verification bypass, subscription spoofing, or similar. See
[SECURITY.md](./SECURITY.md).

## Code of conduct

This project follows the [Contributor Covenant](./CODE_OF_CONDUCT.md).
