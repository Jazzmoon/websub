---
title: Documentation
weight: 1
---

# Documentation

The [README](../README.md) covers what this library does and how to use it.
These pages cover how it is built and why.

| Page | What it answers |
|---|---|
| [Architecture](./architecture.md) | How the modules fit together, and what happens on each request |
| [Design decisions](./design.md) | Why the API looks the way it does, including the choices that could reasonably have gone the other way |
| [Specification notes](./specs.md) | Where WebSub and PubSubHubbub 0.4 differ, where they are silent, and what this library does about it |
| [Conformance suite](./conformance.md) | What is verified, how to run it, and how to add a case |
| [Writing an adapter](./adapters.md) | Supporting another router, and the traps a framework can set |
| [Writing a storage backend](./storage.md) | Implementing `SubscriptionStore` and proving it correct |
| [Releasing](./releasing.md) | How the modules are versioned and tagged together |

API reference lives on
[pkg.go.dev](https://pkg.go.dev/github.com/Jazzmoon/websub). Every exported
symbol has a doc comment, and behavior that follows from the spec links the
section it comes from.
