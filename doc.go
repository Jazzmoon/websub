// Package websub implements [WebSub] and [PubSubHubbub 0.4] for all three
// conformance classes: subscriber, publisher, and hub.
//
// A [Subscriber] discovers a topic's hub, subscribes, answers the hub's
// verification challenge, and receives content distribution requests. A
// [Publisher] advertises its hub to discovering subscribers and pings that
// hub when a topic changes. A [Hub] accepts subscriptions, verifies intent,
// and fans content out.
//
// All three implement [net/http.Handler], so they mount directly on
// net/http.ServeMux, chi, and gorilla/mux. The adapter modules cover gin,
// echo, and fiber.
//
// [ModeWebSub] is the default. Pass [WithMode] for [ModePuSH04], which
// mainly relaxes lease handling. See mode.go for the full set of
// differences.
//
// This module has no dependencies outside the standard library. Storage
// backends live in storage/*, and a protocol-speaking fake hub for your own
// tests lives in websubtest.
//
// [WebSub]: https://www.w3.org/TR/websub/
// [PubSubHubbub 0.4]: https://pubsubhubbub.github.io/PubSubHubbub/pubsubhubbub-core-0.4.html
package websub
