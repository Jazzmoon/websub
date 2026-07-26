package conformance

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/Jazzmoon/websub"
)

// Publisher conformance cases.
//
// https://www.w3.org/TR/websub/#publisher
var publisherCases = []testCase{
	{name: "advertises a hub and a self link", run: publisherAdvertises},
	{name: "advertisement is discoverable", run: publisherIsDiscoverable},
	{name: "treats trailing slashes as distinct topics", run: publisherTrailingSlash},
	{name: "pings the hub with hub.url and hub.topic", run: publisherPings},
	{name: "posts content directly", run: publisherPostsContent},
	{name: "notifies every advertised hub", run: publisherNotifiesAllHubs},
}

func publisherAdvertises(t *testing.T, cfg Config, mode websub.Mode) {
	pub := newPublisher(t, mode, "https://example.com/blog/", "https://hub.example.com/")

	links := pub.Advertise("feed.atom")["Link"]
	base, err := url.Parse("https://example.com/blog/feed.atom")
	if err != nil {
		t.Fatal(err)
	}

	var hubs, selfs []string
	for _, l := range websub.ParseLinkHeader(links, base) {
		if l.HasRel("hub") {
			hubs = append(hubs, l.URL)
		}
		if l.HasRel("self") {
			selfs = append(selfs, l.URL)
		}
	}
	if !slices.Equal(hubs, []string{"https://hub.example.com/"}) {
		t.Errorf("hub links = %v", hubs)
	}
	// The spec asks for exactly one self link.
	if !slices.Equal(selfs, []string{"https://example.com/blog/feed.atom"}) {
		t.Errorf("self links = %v", selfs)
	}
}

func publisherIsDiscoverable(t *testing.T, cfg Config, mode websub.Mode) {
	hub := newFakeHub(t)

	// The publisher advertises the URL it is served at, so it is served
	// before it is built.
	baseURL, attach := cfg.serveDeferred(t)
	pub := newPublisher(t, mode, baseURL, hub.URL())
	attach(pub.Middleware("/feed", http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/atom+xml")
		w.Write([]byte(`<feed xmlns="http://www.w3.org/2005/Atom"/>`))
	})))

	// What the publisher advertises has to be what a subscriber discovers.
	d, err := websub.Discover(testContext(t), baseURL+"/feed")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != hub.URL() {
		t.Errorf("hub = %q, want %q", d.Hub(), hub.URL())
	}
	if want := baseURL + "/feed"; d.Topic != want {
		t.Errorf("topic = %q, want %q", d.Topic, want)
	}
}

func publisherTrailingSlash(t *testing.T, cfg Config, mode websub.Mode) {
	pub := newPublisher(t, mode, "https://example.com/", "https://hub.example.com/")

	// A trailing slash makes a different URL, and a publisher must not
	// quietly normalize one into the other.
	if with, without := pub.TopicURL("/feed/"), pub.TopicURL("/feed"); with == without {
		t.Errorf("TopicURL collapsed %q and %q into the same topic", "/feed/", "/feed")
	}
	if got := pub.TopicURL("/feed/"); got != "https://example.com/feed/" {
		t.Errorf("TopicURL(/feed/) = %q", got)
	}
}

func publisherPings(t *testing.T, cfg Config, mode websub.Mode) {
	hub := newRecordingHub(t)
	pub := newPublisher(t, mode, "https://example.com/blog/", hub.URL())

	if err := pub.Publish(testContext(t), "feed.atom", "", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	got := hub.Received()
	if len(got) != 1 {
		t.Fatalf("the hub received %d requests, want 1", len(got))
	}
	if m := got[0].Form.Get("hub.mode"); m != "publish" {
		t.Errorf("hub.mode = %q, want publish", m)
	}

	want := "https://example.com/blog/feed.atom"
	if u := got[0].Form.Get("hub.url"); u != want {
		t.Errorf("hub.url = %q, want %q", u, want)
	}
	// Sent alongside hub.url because a number of hubs read that name.
	if topic := got[0].Form.Get("hub.topic"); topic != want {
		t.Errorf("hub.topic = %q, want %q", topic, want)
	}
}

func publisherPostsContent(t *testing.T, cfg Config, mode websub.Mode) {
	hub := newRecordingHub(t)
	pub := newPublisher(t, mode, "https://example.com/blog/", hub.URL())

	payload := `{"post":"new"}`
	if err := pub.Publish(testContext(t), "feed.atom", "application/json", []byte(payload)); err != nil {
		t.Fatalf("Publish: %v", err)
	}

	got := hub.Received()
	if len(got) != 1 {
		t.Fatalf("the hub received %d requests, want 1", len(got))
	}
	if got[0].Body != payload {
		t.Errorf("body = %q, want %q", got[0].Body, payload)
	}
	if got[0].ContentType != "application/json" {
		t.Errorf("content type = %q", got[0].ContentType)
	}

	base, err := url.Parse(hub.URL())
	if err != nil {
		t.Fatal(err)
	}
	var self string
	for _, l := range websub.ParseLinkHeader(got[0].Links, base) {
		if l.HasRel("self") {
			self = l.URL
		}
	}
	if self != "https://example.com/blog/feed.atom" {
		t.Errorf("self link = %q, want the topic the content belongs to", self)
	}
}

func publisherNotifiesAllHubs(t *testing.T, cfg Config, mode websub.Mode) {
	first, second := newRecordingHub(t), newRecordingHub(t)
	pub := newPublisher(t, mode, "https://example.com/", first.URL(), second.URL())

	if err := pub.Publish(testContext(t), "feed", "", nil); err != nil {
		t.Fatalf("Publish: %v", err)
	}
	if len(first.Received()) != 1 || len(second.Received()) != 1 {
		t.Errorf("hubs received %d and %d requests, want 1 each",
			len(first.Received()), len(second.Received()))
	}
}

func newPublisher(t *testing.T, mode websub.Mode, base string, hubs ...string) *websub.Publisher {
	t.Helper()

	pub, err := websub.NewPublisher(base, websub.WithMode(mode), websub.WithHubs(hubs...))
	if err != nil {
		t.Fatalf("NewPublisher: %v", err)
	}
	return pub
}

// recordingHub captures what a publisher sends it.
type recordingHub struct {
	server *httptest.Server

	mu       sync.Mutex
	requests []PublishRequest
}

// PublishRequest is one publish notification as a hub saw it.
type PublishRequest struct {
	Form        url.Values
	ContentType string
	Body        string
	Links       []string
}

func newRecordingHub(t *testing.T) *recordingHub {
	t.Helper()

	h := &recordingHub{}
	h.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		req := PublishRequest{
			ContentType: r.Header.Get("Content-Type"),
			Body:        string(body),
			Links:       r.Header.Values("Link"),
		}
		if strings.HasPrefix(req.ContentType, "application/x-www-form-urlencoded") {
			req.Form, _ = url.ParseQuery(req.Body)
		}

		h.mu.Lock()
		h.requests = append(h.requests, req)
		h.mu.Unlock()

		w.WriteHeader(http.StatusNoContent)
	}))
	t.Cleanup(h.server.Close)
	return h
}

func (h *recordingHub) URL() string { return h.server.URL }

func (h *recordingHub) Received() []PublishRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.requests)
}
