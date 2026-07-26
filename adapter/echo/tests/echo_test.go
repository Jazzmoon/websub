// Package tests replays the shared conformance suite through the echo
// adapter. The cases are identical to the ones the core module runs, so a
// failure here means the wrapping broke something rather than the protocol
// being wrong.
package tests

import (
	"net/http"
	"testing"

	"github.com/labstack/echo/v4"

	websubecho "github.com/Jazzmoon/websub/adapter/echo"
	"github.com/Jazzmoon/websub/tests/conformance"
)

func config() conformance.Config {
	return conformance.Config{
		Wrap: func(h http.Handler) http.Handler {
			e := echo.New()
			e.HideBanner = true
			e.HidePort = true
			// A wildcard, because a subscriber's callbacks live under a
			// prefix rather than at one exact path.
			e.Any("/*", websubecho.Handler(h))
			return e
		},
	}
}

func TestConformance(t *testing.T) {
	t.Parallel()
	conformance.Run(t, config())
}

// TestPassthrough checks the request and response details the protocol
// depends on and a router is most likely to mangle.
func TestPassthrough(t *testing.T) {
	t.Parallel()
	conformance.RunPassthrough(t, config())
}
