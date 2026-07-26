package tests

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Jazzmoon/websub"
)

// Discovery from the document body, used when the topic advertises through
// markup rather than HTTP headers.

// serveDoc returns a server that answers with the given content type and
// body and no Link headers.
func serveDoc(t *testing.T, contentType, body string) *httptest.Server {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		} else {
			// Stop net/http sniffing a type back in.
			w.Header()["Content-Type"] = nil
		}
		w.Write([]byte(body))
	}))
	t.Cleanup(server.Close)
	return server
}

func TestDiscoverAtom(t *testing.T) {
	t.Parallel()

	doc := `<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>Example</title>
  <link rel="hub" href="https://hub.example.com/"/>
  <link rel="self" href="https://example.com/feed.atom"/>
  <link rel="alternate" type="text/html" href="https://example.com/"/>
  <entry><link rel="alternate" href="https://example.com/post/1"/></entry>
</feed>`

	server := serveDoc(t, "application/atom+xml", doc)
	d, err := websub.Discover(testContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != "https://hub.example.com/" {
		t.Errorf("hub = %q", d.Hub())
	}
	if d.Topic != "https://example.com/feed.atom" {
		t.Errorf("topic = %q", d.Topic)
	}
}

func TestDiscoverRSSWithAtomLink(t *testing.T) {
	t.Parallel()

	doc := `<?xml version="1.0"?>
<rss version="2.0" xmlns:atom="http://www.w3.org/2005/Atom">
  <channel>
    <title>Example</title>
    <link>https://example.com/</link>
    <atom:link rel="hub" href="https://hub.example.com/"/>
    <atom:link rel="self" href="https://example.com/rss.xml" type="application/rss+xml"/>
  </channel>
</rss>`

	server := serveDoc(t, "application/rss+xml", doc)
	d, err := websub.Discover(testContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != "https://hub.example.com/" {
		t.Errorf("hub = %q", d.Hub())
	}
	// The plain RSS <link> carries no rel, so it must not be mistaken for
	// the self relation.
	if d.Topic != "https://example.com/rss.xml" {
		t.Errorf("topic = %q", d.Topic)
	}
}

func TestDiscoverHTML(t *testing.T) {
	t.Parallel()

	doc := `<!DOCTYPE html>
<html>
  <head>
    <!-- <link rel="hub" href="https://decoy.example.com/"> -->
    <meta charset="utf-8">
    <title>Example</title>
    <link rel="stylesheet" href="/style.css">
    <link rel='hub' href='https://hub.example.com/'>
    <link rel=self href=/canonical>
    <script>var s = "<link rel=\"hub\" href=\"https://script.example.com/\">";</script>
  </head>
  <body><p>hello</p></body>
</html>`

	server := serveDoc(t, "text/html; charset=utf-8", doc)
	d, err := websub.Discover(testContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != "https://hub.example.com/" {
		t.Errorf("hub = %q, want the one outside the comment and the script", d.Hub())
	}
	if want := server.URL + "/canonical"; d.Topic != want {
		t.Errorf("topic = %q, want %q", d.Topic, want)
	}
	if len(d.Hubs) != 1 {
		t.Errorf("hubs = %v, want exactly one", d.Hubs)
	}
}

func TestDiscoverHTMLAnchor(t *testing.T) {
	t.Parallel()

	// RFC 8288 Appendix A allows an anchor to carry a link relation too.
	doc := `<html><body><a rel="hub" href="https://hub.example.com/">hub</a></body></html>`

	server := serveDoc(t, "text/html", doc)
	d, err := websub.Discover(testContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != "https://hub.example.com/" {
		t.Errorf("hub = %q", d.Hub())
	}
}

func TestDiscoverHTMLEntitiesInHref(t *testing.T) {
	t.Parallel()

	doc := `<html><head><link rel="hub" href="https://hub.example.com/?a=1&amp;b=2"></head></html>`

	server := serveDoc(t, "text/html", doc)
	d, err := websub.Discover(testContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != "https://hub.example.com/?a=1&b=2" {
		t.Errorf("hub = %q, want the entity decoded", d.Hub())
	}
}

func TestDiscoverHeadersBeatDocument(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", `<https://header.example.com/>; rel="hub"`)
		w.Header().Add("Link", `<https://example.com/header-self>; rel="self"`)
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte(`<html><head>
			<link rel="hub" href="https://document.example.com/">
			<link rel="self" href="https://example.com/document-self">
		</head></html>`))
	}))
	t.Cleanup(server.Close)

	d, err := websub.Discover(testContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != "https://header.example.com/" {
		t.Errorf("hub = %q, want the header to win", d.Hub())
	}
	if d.Topic != "https://example.com/header-self" {
		t.Errorf("topic = %q, want the header to win", d.Topic)
	}
	if len(d.Hubs) != 1 {
		t.Errorf("hubs = %v, want only the header hub", d.Hubs)
	}
}

func TestDiscoverHeaderSelfWithDocumentHub(t *testing.T) {
	t.Parallel()

	// Each relation falls back on its own, so a self link in the headers and
	// a hub in the document combine.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", `<https://example.com/canonical>; rel="self"`)
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte(`<html><head><link rel="hub" href="https://hub.example.com/"></head></html>`))
	}))
	t.Cleanup(server.Close)

	d, err := websub.Discover(testContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Hub() != "https://hub.example.com/" {
		t.Errorf("hub = %q", d.Hub())
	}
	if d.Topic != "https://example.com/canonical" {
		t.Errorf("topic = %q", d.Topic)
	}
}

func TestDiscoverSniffsUnknownContentType(t *testing.T) {
	t.Parallel()

	cases := map[string]string{
		"xml declaration": `<?xml version="1.0"?><feed><link rel="hub" href="https://hub.example.com/"/></feed>`,
		"bare html":       `<html><head><link rel="hub" href="https://hub.example.com/"></head></html>`,
	}
	for name, doc := range cases {
		t.Run(name, func(t *testing.T) {
			server := serveDoc(t, "application/octet-stream", doc)
			d, err := websub.Discover(testContext(t), server.URL)
			if err != nil {
				t.Fatalf("Discover: %v", err)
			}
			if d.Hub() != "https://hub.example.com/" {
				t.Errorf("hub = %q", d.Hub())
			}
		})
	}
}

func TestDiscoverPuSH04SkipsUndeclaredDocuments(t *testing.T) {
	t.Parallel()

	// Under 0.4 document discovery is best effort, so an unrecognized media
	// type is not sniffed.
	doc := `<html><head><link rel="hub" href="https://hub.example.com/"></head></html>`
	server := serveDoc(t, "application/octet-stream", doc)

	sub, _ := newTestSubscriber(t, nil, websub.WithMode(websub.ModePuSH04))
	if _, err := sub.Discover(testContext(t), server.URL); !errors.Is(err, websub.ErrDiscoveryFailed) {
		t.Fatalf("err = %v, want ErrDiscoveryFailed", err)
	}

	// The same document with a declared media type is still parsed.
	declared := serveDoc(t, "text/html", doc)
	d, err := sub.Discover(testContext(t), declared.URL)
	if err != nil {
		t.Fatalf("Discover with a declared type: %v", err)
	}
	if d.Hub() != "https://hub.example.com/" {
		t.Errorf("hub = %q", d.Hub())
	}
}

func TestDiscoverMalformedDocuments(t *testing.T) {
	t.Parallel()

	// None of these should panic or hang; they simply advertise no hub.
	cases := map[string]struct{ contentType, body string }{
		"truncated html":      {"text/html", `<html><head><link rel="hub" href=`},
		"unclosed comment":    {"text/html", `<html><!-- <link rel="hub" href="https://x/">`},
		"unclosed script":     {"text/html", `<html><script>var x = "<link rel=hub href=https://x/>";`},
		"truncated xml":       {"application/atom+xml", `<?xml version="1.0"?><feed><link rel="hub"`},
		"not markup at all":   {"text/html", "just some text"},
		"empty":               {"text/html", ""},
		"angle brackets only": {"text/html", "<<<<>>>><"},
		"link without href":   {"text/html", `<link rel="hub">`},
		"link without rel":    {"text/html", `<link href="https://hub.example.com/">`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			server := serveDoc(t, tc.contentType, tc.body)
			if _, err := websub.Discover(testContext(t), server.URL); !errors.Is(err, websub.ErrDiscoveryFailed) {
				t.Errorf("err = %v, want ErrDiscoveryFailed", err)
			}
		})
	}
}

func TestDiscoverOversizedDocumentIsTruncated(t *testing.T) {
	t.Parallel()

	// The hub link sits past the read limit, so it is never seen. The point
	// is that a runaway topic cannot exhaust memory.
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		w.Write([]byte("<html><head>"))
		padding := make([]byte, 1024)
		for i := range padding {
			padding[i] = ' '
		}
		for range (websub.MaxDiscoveryBody / len(padding)) + 1 {
			w.Write(padding)
		}
		w.Write([]byte(`<link rel="hub" href="https://hub.example.com/"></head></html>`))
	}))
	t.Cleanup(server.Close)

	if _, err := websub.Discover(testContext(t), server.URL); !errors.Is(err, websub.ErrDiscoveryFailed) {
		t.Errorf("err = %v, want ErrDiscoveryFailed", err)
	}
}

func TestSubscribeUsesDocumentSelfAsTopic(t *testing.T) {
	t.Parallel()

	hub := newTestHub(t)

	// The subscription must be sent for the self URL, which is not the URL
	// discovery started from.
	var server *httptest.Server
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/atom+xml")
		w.Write([]byte(`<feed xmlns="http://www.w3.org/2005/Atom">
			<link rel="hub" href="` + hub.URL() + `"/>
			<link rel="self" href="` + server.URL + `/canonical"/>
		</feed>`))
	}))
	t.Cleanup(server.Close)

	sub, _ := newTestSubscriber(t, nil)
	active, err := subscribeAndAwait(testContext(t), sub, server.URL+"/alias")
	if err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	if want := server.URL + "/canonical"; active.Topic != want {
		t.Errorf("topic = %q, want %q", active.Topic, want)
	}
	if got := hub.lastForm().Get("hub.topic"); got != server.URL+"/canonical" {
		t.Errorf("hub.topic = %q, want the self URL", got)
	}
}
