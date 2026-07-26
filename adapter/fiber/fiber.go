// Package websubfiber mounts websub handlers on a [fiber] app.
//
// Fiber runs on fasthttp rather than net/http, so unlike the other adapters
// this one is a real translation: fiber's adaptor rebuilds each request as a
// [net/http.Request] and copies the response back. That matters here,
// because the protocol depends on details the translation has to preserve
// exactly. A signature is computed over the request body byte for byte, and
// discovery depends on repeated Link headers surviving as separate values.
// This module's tests replay the whole conformance suite through the bridge
// for that reason.
//
//	sub, err := websub.NewSubscriber("https://example.com/websub/")
//	app := fiber.New()
//	app.All("/websub/*", websubfiber.Handler(sub))
//
// Note the wildcard. Each subscription gets its own callback below the URL
// the subscriber was built with, so the route must match a prefix rather
// than one exact path. A hub serves a single URL and needs no wildcard:
//
//	app.Post("/hub", websubfiber.Handler(hub))
//
// A publisher advertises its hub through response headers rather than
// serving a route of its own, so wrap whatever already serves the topic:
//
//	app.Get("/feed", websubfiber.Handler(publisher.Middleware("/feed", feed)))
//
// [fiber]: https://gofiber.io
package websubfiber

import (
	"net/http"

	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/adaptor"
	"github.com/valyala/fasthttp"
)

// Handler adapts a websub handler, meaning a websub.Subscriber,
// websub.Publisher middleware, or websub.Hub, for use as a [fiber.Handler].
func Handler(h http.Handler) fiber.Handler {
	return adaptor.HTTPHandler(restoreRepeatedHeaders(h))
}

// restoreRepeatedHeaders puts back request headers that appeared more than
// once and were collapsed to a single value on the way through fiber's
// adaptor.
//
// fasthttp keeps every value, but the conversion to a [net/http.Request]
// keeps only the last one for a given name. WebSub sends two Link headers on
// a content distribution request, one rel=hub and one rel=self, so without
// this a hub receiving content posted directly sees whichever happened to be
// sent last and a subscriber cannot check the topic a delivery claims to be
// for.
//
// Only names that actually repeat are rewritten, so everything the adaptor
// got right is left alone.
func restoreRepeatedHeaders(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, ok := r.Context().(*fasthttp.RequestCtx)
		if !ok {
			// Not reached through fiber's adaptor, so there is nothing to
			// repair.
			next.ServeHTTP(w, r)
			return
		}

		original := make(map[string][]string)
		ctx.Request.Header.VisitAll(func(name, value []byte) {
			canonical := http.CanonicalHeaderKey(string(name))
			original[canonical] = append(original[canonical], string(value))
		})
		for name, values := range original {
			if len(values) > 1 {
				r.Header[name] = values
			}
		}

		next.ServeHTTP(w, r)
	})
}
