package tests

import (
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Jazzmoon/websub"
)

// Publisher behavior that is this package's own API rather than spec
// conformance. The protocol cases live in internal/conformance.

func TestNewPublisherValidation(t *testing.T) {
	t.Parallel()

	if _, err := websub.NewPublisher("/relative", websub.WithHubs("https://hub.example.com/")); err == nil {
		t.Error("a relative base URL was accepted")
	}
	if _, err := websub.NewPublisher("https://example.com"); err == nil {
		t.Error("a publisher with no hub was accepted")
	}
}

func TestPublisherHubs(t *testing.T) {
	t.Parallel()

	pub, err := websub.NewPublisher("https://example.com",
		websub.WithHubs("https://a.example.com/"), websub.WithHubs("https://b.example.com/"))
	if err != nil {
		t.Fatal(err)
	}

	// WithHubs accumulates rather than replacing.
	want := []string{"https://a.example.com/", "https://b.example.com/"}
	if got := pub.Hubs(); !slices.Equal(got, want) {
		t.Errorf("Hubs() = %v, want %v", got, want)
	}

	// The slice handed out is a copy, so a caller cannot rewrite the
	// publisher's configuration through it.
	pub.Hubs()[0] = "https://attacker.example.com/"
	if pub.Hubs()[0] != "https://a.example.com/" {
		t.Error("Hubs() exposes the publisher's own slice")
	}
}

func TestPublisherTopicURL(t *testing.T) {
	t.Parallel()

	pub, err := websub.NewPublisher("https://example.com/blog/", websub.WithHubs("https://hub.example.com/"))
	if err != nil {
		t.Fatal(err)
	}

	cases := map[string]string{
		"feed.atom":                   "https://example.com/blog/feed.atom",
		"/feed.atom":                  "https://example.com/feed.atom",
		"https://other.example.com/f": "https://other.example.com/f",
		"":                            "https://example.com/blog/",
		"../feed":                     "https://example.com/feed",
	}
	for topic, want := range cases {
		if got := pub.TopicURL(topic); got != want {
			t.Errorf("TopicURL(%q) = %q, want %q", topic, got, want)
		}
	}
}

func TestPublisherMiddlewarePreservesHandlerHeaders(t *testing.T) {
	t.Parallel()

	pub, err := websub.NewPublisher("https://example.com", websub.WithHubs("https://hub.example.com/"))
	if err != nil {
		t.Fatal(err)
	}
	next := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", `<https://example.com/prev>; rel="prev"`)
		w.Header().Set("Cache-Control", "max-age=60")
		w.WriteHeader(http.StatusOK)
	})

	rec := httptest.NewRecorder()
	pub.Middleware("/feed", next).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/feed", nil))

	if got := len(rec.Header().Values("Link")); got != 3 {
		t.Errorf("got %d Link headers, want 3: %q", got, rec.Header().Values("Link"))
	}
	if rec.Header().Get("Cache-Control") != "max-age=60" {
		t.Error("the handler's own headers were dropped")
	}
}

func TestPublishReportsFailuresWithoutSkippingHubs(t *testing.T) {
	t.Parallel()

	broken, working := newCountingHub(t, http.StatusInternalServerError), newCountingHub(t, http.StatusNoContent)
	pub, err := websub.NewPublisher("https://example.com/",
		websub.WithHubs(broken.URL(), working.URL()))
	if err != nil {
		t.Fatal(err)
	}

	err = pub.Publish(testContext(t), "feed", "", nil)
	if err == nil {
		t.Fatal("Publish returned nil despite a hub failing")
	}
	if !strings.Contains(err.Error(), "500") {
		t.Errorf("the error does not mention the status: %v", err)
	}
	// One hub failing must not stop the others being told.
	if working.count() != 1 {
		t.Error("the working hub was never notified")
	}
}

func TestPublishUnreachableHub(t *testing.T) {
	t.Parallel()

	pub, err := websub.NewPublisher("https://example.com/", websub.WithHubs("http://127.0.0.1:1/hub"))
	if err != nil {
		t.Fatal(err)
	}
	if err := pub.Publish(testContext(t), "feed", "", nil); err == nil {
		t.Fatal("Publish returned nil for an unreachable hub")
	}
}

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
