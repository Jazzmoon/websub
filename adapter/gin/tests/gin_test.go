// Package tests replays the shared conformance suite through the gin
// adapter. The cases are identical to the ones the core module runs, so a
// failure here means the wrapping broke something rather than the protocol
// being wrong.
package tests

import (
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"

	websubgin "github.com/Jazzmoon/websub/adapter/gin"
	"github.com/Jazzmoon/websub/tests/conformance"
)

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	m.Run()
}

func config() conformance.Config {
	return conformance.Config{
		Wrap: func(h http.Handler) http.Handler {
			r := gin.New()
			// A wildcard, because a subscriber's callbacks live under a
			// prefix rather than at one exact path.
			r.Any("/*callback", websubgin.Handler(h))
			return r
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
