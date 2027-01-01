package websubrocks_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

// Test 201: the topic has moved, temporarily, and the new URL names itself.
func TestRocksSubscribeToRedirectedTopic(t *testing.T) {
	t.Parallel()

	for name, status := range map[string]int{"201 temporary": http.StatusFound, "202 permanent": http.StatusMovedPermanently} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			hub := internal.NewTestHub(t)
			var topic *httptest.Server
			topic = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				moved := topic.URL + "/feed?redirect=complete"
				if r.URL.Query().Get("redirect") == "" {
					http.Redirect(w, r, moved, status)
					return
				}
				w.Header().Add("Link", "<"+moved+`>; rel="self"`)
				w.Header().Add("Link", "<"+hub.URL()+`>; rel="hub"`)
			}))
			t.Cleanup(topic.Close)
			sub, _ := internal.NewTestSubscriber(t, nil)

			active, err := internal.SubscribeAndAwait(internal.TestContext(t), sub, topic.URL+"/feed")
			if err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			if want := topic.URL + "/feed?redirect=complete"; active.Topic != want {
				t.Errorf("topic = %q, want %q", active.Topic, want)
			}
		})
	}
}

// Tests 203 and 204: the hub redirects the subscription request, which has to
// arrive at the new URL as the same POST.
func TestRocksSubscribeThroughRedirectedHub(t *testing.T) {
	t.Parallel()

	for name, status := range map[string]int{"203 temporary": http.StatusTemporaryRedirect, "204 permanent": http.StatusPermanentRedirect} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			real := internal.NewTestHub(t)
			moved := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, real.URL(), status)
			}))
			t.Cleanup(moved.Close)
			sub, _ := internal.NewTestSubscriber(t, nil)

			_, err := internal.SubscribeAndAwait(internal.TestContext(t), sub, "https://example.com/feed", websub.WithHub(moved.URL))
			if err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			if got := real.LastForm().Get("hub.topic"); got != "https://example.com/feed" {
				t.Errorf("hub.topic at the new hub = %q", got)
			}
		})
	}
}

// Test 104: Link headers win over the links inside an Atom feed.
func TestRocksHeaderLinksBeatFeedLinks(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/xml")
		w.Header().Add("Link", `<https://example.com/feed>; rel="self"`)
		w.Header().Add("Link", `<https://hub.example/right>; rel="hub"`)
		io.WriteString(w, `<?xml version="1.0"?><feed xmlns="http://www.w3.org/2005/Atom">`+
			`<link rel="hub" href="https://hub.example/wrong"/><link rel="self" href="https://example.com/feed"/></feed>`)
	}))
	t.Cleanup(server.Close)

	d, err := websub.Discover(internal.TestContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != "https://hub.example/right" {
		t.Errorf("hub = %q, want the one from the header", d.Hub())
	}
}

// Test 102, and the way the suite publishes: unknown parameters are ignored,
// and a ping naming only hub.topic is delivered with the topic's content type.
func TestRocksHubRequests(t *testing.T) {
	t.Parallel()

	ctx := internal.TestContext(t)
	topic := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		io.WriteString(w, `{"items":[]}`)
	}))
	t.Cleanup(topic.Close)

	var mu sync.Mutex
	var contentType, body string
	callback := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			io.WriteString(w, r.URL.Query().Get("hub.challenge"))
			return
		}
		b, _ := io.ReadAll(r.Body)
		mu.Lock()
		contentType, body = r.Header.Get("Content-Type"), string(b)
		mu.Unlock()
	}))
	t.Cleanup(callback.Close)

	server := httptest.NewUnstartedServer(nil)
	hub, err := websub.NewHub("http://" + server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server.Config.Handler = hub
	server.Start()
	t.Cleanup(server.Close)

	post := func(form url.Values) {
		resp, err := http.Post(server.URL, "application/x-www-form-urlencoded", strings.NewReader(form.Encode()))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			t.Fatalf("hub answered %d to %v", resp.StatusCode, form)
		}
	}
	post(url.Values{"hub.mode": {"subscribe"}, "hub.topic": {topic.URL}, "hub.callback": {callback.URL},
		"foo": {"bar"}, "hub.foo": {"hub.bar"}})
	internal.WaitFor(t, "the subscription", func() bool {
		subs, err := hub.Subscriptions(ctx, topic.URL)
		return err == nil && len(subs) == 1
	})
	post(url.Values{"hub.mode": {"publish"}, "hub.topic": {topic.URL}})
	internal.WaitFor(t, "a delivery", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return body != ""
	})

	mu.Lock()
	defer mu.Unlock()
	if body != `{"items":[]}` || contentType != "application/json" {
		t.Errorf("delivered %q as %q", body, contentType)
	}
}
