<!--
Thanks for the PR. Two things that speed up review a lot:
- Keep the root module dependency free. New framework or storage support
  belongs in adapter/* or storage/* as its own module.
- If you touched anything HTTP facing (Subscriber, Publisher, Hub), the
  tests cases should still pass.
-->

## What does this change?

<!-- One or two sentences. Link any related issue with "Closes #123". -->

## Which module(s)?

- [ ] core
- [ ] adapter/gin
- [ ] adapter/echo
- [ ] adapter/fiber
- [ ] storage/redis
- [ ] storage/postgres
- [ ] storage/sqlite
- [ ] websubtest
- [ ] docs / examples only

## Type of change

- [ ] Bug fix
- [ ] New feature (adapter, storage backend, core capability)
- [ ] Spec conformance fix (please link the relevant spec section)
- [ ] Breaking change to a public API
- [ ] Documentation / examples
- [ ] Internal or test only, no user facing change

## Checklist

- [ ] `go test ./... -race` passes in every module I touched
- [ ] `go vet ./...` and `gofmt -l .` are clean
- [ ] I added or updated tests covering this change
- [ ] If this touches signature verification or request parsing, I ran the
      fuzz target for at least 60s
- [ ] Every new exported symbol has a doc comment
- [ ] I updated the README or examples if user facing behavior changed
- [ ] If this is a breaking change, I explained the migration path below

## Breaking change details (if applicable)

<!-- What breaks, and what should consumers do instead? -->

## Anything else reviewers should know?
