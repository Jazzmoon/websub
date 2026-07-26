// Package conformance holds the WebSub and PubSubHubbub 0.4 conformance
// cases for this package, written so they can be replayed against a websub
// handler mounted behind any router.
//
// The core module runs them directly. Each adapter module runs the same
// cases through its own wrapper, which is where a bug in the wrapping shows
// up: a framework that drops a header, rewrites a path, or consumes the
// request body breaks a case here rather than in production. If you are
// writing an adapter of your own, run them the same way:
//
//	func TestConformance(t *testing.T) {
//		conformance.Run(t, conformance.Config{
//			Wrap: func(h http.Handler) http.Handler { return myAdapter(h) },
//		})
//	}
//
// This package is a test helper. It carries no compatibility promise, and
// the set of cases grows whenever a conformance gap is found.
package conformance

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// Config describes the implementation under test.
//
// Set at most one of Wrap and Serve. Wrap suits any router that is itself an
// [http.Handler], which is most of them. Serve exists for frameworks built
// on something other than net/http, where running the framework's own server
// is the only faithful test.
type Config struct {
	// Wrap mounts a websub handler behind the router under test and returns
	// something serving the same requests. Nil means test the handler
	// directly, which is what the core module does.
	//
	// The handler must be mounted so that every path below the root reaches
	// it, since a subscriber's callbacks live under a prefix.
	Wrap func(http.Handler) http.Handler

	// Serve mounts a websub handler on the router under test, starts it, and
	// returns the base URL it is reachable at. It must register its own
	// cleanup. When nil, the suite serves Wrap(h) on an httptest server.
	Serve func(t *testing.T, h http.Handler) string

	// Modes restricts the run to particular spec modes. Empty means every
	// mode a case declares support for.
	Modes []websub.Mode
}

func (c Config) wrap(h http.Handler) http.Handler {
	if c.Wrap == nil {
		return h
	}
	return c.Wrap(h)
}

// serve starts h behind the router under test and returns its base URL.
func (c Config) serve(t *testing.T, h http.Handler) string {
	t.Helper()

	if c.Serve != nil {
		return c.Serve(t, h)
	}
	server := httptest.NewServer(c.wrap(h))
	t.Cleanup(server.Close)
	return server.URL
}

// serveDeferred is for handlers that have to be told the URL they are served
// at before they can be built, which both a hub and a publisher do. It
// starts serving first and accepts the real handler afterward.
func (c Config) serveDeferred(t *testing.T) (baseURL string, attach func(http.Handler)) {
	t.Helper()

	d := &deferredHandler{}
	return c.serve(t, d), d.attach
}

type deferredHandler struct{ handler atomic.Pointer[http.Handler] }

func (d *deferredHandler) attach(h http.Handler) { d.handler.Store(&h) }

func (d *deferredHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h := d.handler.Load(); h != nil {
		(*h).ServeHTTP(w, r)
		return
	}
	http.Error(w, "handler not attached yet", http.StatusServiceUnavailable)
}

func (c Config) modes() []websub.Mode {
	if len(c.Modes) > 0 {
		return c.Modes
	}
	return []websub.Mode{websub.ModeWebSub, websub.ModePuSH04}
}

// timeout bounds every case. Cases wait on channels rather than sleeping, so
// this only ever fires on a real failure.
const timeout = 15 * time.Second

// A caseFn is one conformance case, run against one mode.
type caseFn func(t *testing.T, cfg Config, mode websub.Mode)

// A testCase pairs a case with the modes it applies to. A case listing one
// mode runs only there, which keeps behavior shared by both specs from
// being tested twice for no reason.
type testCase struct {
	name  string
	modes []websub.Mode
	run   caseFn
}

func (tc testCase) appliesTo(mode websub.Mode) bool {
	if len(tc.modes) == 0 {
		return true
	}
	for _, m := range tc.modes {
		if m == mode {
			return true
		}
	}
	return false
}

// Run executes every conformance case for all three roles.
func Run(t *testing.T, cfg Config) {
	t.Run("subscriber", func(t *testing.T) { RunSubscriber(t, cfg) })
	t.Run("publisher", func(t *testing.T) { RunPublisher(t, cfg) })
	t.Run("hub", func(t *testing.T) { RunHub(t, cfg) })
}

// RunSubscriber executes the subscriber conformance cases: discovery,
// subscription requests, verification of intent, denial, and authenticated
// content distribution.
func RunSubscriber(t *testing.T, cfg Config) { runCases(t, cfg, subscriberCases) }

// RunPublisher executes the publisher conformance cases: discovery
// advertisement and both publishing methods.
func RunPublisher(t *testing.T, cfg Config) { runCases(t, cfg, publisherCases) }

// RunHub executes the hub conformance cases: subscription handling, lease
// policy, verification, and content distribution.
func RunHub(t *testing.T, cfg Config) { runCases(t, cfg, hubCases) }

func runCases(t *testing.T, cfg Config, cases []testCase) {
	t.Helper()

	for _, mode := range cfg.modes() {
		t.Run(mode.String(), func(t *testing.T) {
			for _, tc := range cases {
				if !tc.appliesTo(mode) {
					continue
				}
				t.Run(tc.name, func(t *testing.T) {
					t.Parallel()
					tc.run(t, cfg, mode)
				})
			}
		})
	}
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), timeout)
	t.Cleanup(cancel)
	return ctx
}
