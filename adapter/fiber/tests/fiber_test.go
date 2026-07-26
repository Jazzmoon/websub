// Package tests replays the shared conformance suite through the fiber
// adapter.
//
// This is the adapter that most needs it. Fiber runs on fasthttp, so every
// request crosses a translation layer in both directions, and the protocol
// depends on details that translation has to get exactly right: body bytes
// for signature verification, repeated Link headers for discovery, and query
// encoding for the verification challenge.
//
// The suite is run against a real fiber server on a real listener rather
// than through fiber's net/http bridge, because the bridge has losses of its
// own that a deployed fiber app never sees.
package tests

import (
	"context"
	"net"
	"net/http"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"

	websubfiber "github.com/Jazzmoon/websub/adapter/fiber"
	"github.com/Jazzmoon/websub/tests/conformance"
)

func config() conformance.Config {
	return conformance.Config{
		Serve: func(t *testing.T, h http.Handler) string {
			t.Helper()

			app := fiber.New(fiber.Config{
				DisableStartupMessage: true,
				// The suite deliberately sends bodies over the handler's own
				// limit, to check the handler rejects them rather than fiber
				// rejecting them first.
				BodyLimit: 64 << 20,
			})
			// A wildcard, because a subscriber's callbacks live under a
			// prefix rather than at one exact path.
			app.All("/*", websubfiber.Handler(h))

			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listening: %v", err)
			}
			go app.Listener(ln)

			t.Cleanup(func() {
				ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancel()
				app.ShutdownWithContext(ctx)
			})
			return "http://" + ln.Addr().String()
		},
	}
}

func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, config())
}

// TestPassthrough checks the request and response details the protocol
// depends on, which for this adapter is the whole point.
func TestPassthrough(t *testing.T) {
	t.Parallel()
	conformance.RunPassthrough(t, config())
}
