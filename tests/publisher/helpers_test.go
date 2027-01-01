package publisher_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

// countingHub answers with a fixed status and counts what it receives.
type countingHub struct {
	server *httptest.Server
	mu     sync.Mutex
	seen   int
}

func newCountingHub(t *testing.T, status int) *countingHub {
	t.Helper()

	h := &countingHub{}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		h.mu.Lock()
		h.seen++
		h.mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(h.server.Close)
	return h
}

func (h *countingHub) URL() string { return h.server.URL }

func (h *countingHub) count() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.seen
}
