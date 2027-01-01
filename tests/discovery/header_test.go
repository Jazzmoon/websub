package discovery_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"testing"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

func TestParseLinkHeader(t *testing.T) {
	t.Parallel()

	base, err := url.Parse("https://example.com/blog/feed")
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name  string
		input []string
		want  []websub.Link
	}{
		{
			name:  "one link",
			input: []string{`<https://hub.example.com/>; rel="hub"`},
			want:  []websub.Link{{URL: "https://hub.example.com/", Rels: []string{"hub"}}},
		},
		{
			name:  "two links in one header",
			input: []string{`<https://hub.example.com/>; rel="hub", <https://example.com/feed>; rel="self"`},
			want: []websub.Link{
				{URL: "https://hub.example.com/", Rels: []string{"hub"}},
				{URL: "https://example.com/feed", Rels: []string{"self"}},
			},
		},
		{
			name:  "two headers",
			input: []string{`<https://hub.example.com/>; rel="hub"`, `<https://example.com/feed>; rel=self`},
			want: []websub.Link{
				{URL: "https://hub.example.com/", Rels: []string{"hub"}},
				{URL: "https://example.com/feed", Rels: []string{"self"}},
			},
		},
		{
			name:  "several rels on one link",
			input: []string{`<https://example.com/feed>; rel="self hub"`},
			want:  []websub.Link{{URL: "https://example.com/feed", Rels: []string{"self", "hub"}}},
		},
		{
			name:  "relative target resolves against the document",
			input: []string{`</hub>; rel="hub"`},
			want:  []websub.Link{{URL: "https://example.com/hub", Rels: []string{"hub"}}},
		},
		{
			name:  "comma inside a quoted parameter",
			input: []string{`<https://hub.example.com/>; rel="hub"; title="one, two"`},
			want:  []websub.Link{{URL: "https://hub.example.com/", Rels: []string{"hub"}}},
		},
		{
			name:  "rel is matched case insensitively",
			input: []string{`<https://hub.example.com/>; REL="HUB"`},
			want:  []websub.Link{{URL: "https://hub.example.com/", Rels: []string{"hub"}}},
		},
		{
			name:  "extra parameters are ignored",
			input: []string{`<https://hub.example.com/>; type="text/html"; rel="hub"; hreflang=en`},
			want:  []websub.Link{{URL: "https://hub.example.com/", Rels: []string{"hub"}}},
		},
		{
			name:  "links without a rel are skipped",
			input: []string{`<https://example.com/x>; title="no rel"`},
			want:  nil,
		},
		{
			name:  "unterminated target is skipped",
			input: []string{`<https://example.com/x; rel="hub"`},
			want:  nil,
		},
		{
			name:  "garbage is skipped",
			input: []string{`not a link at all`, ``, `;;;`},
			want:  nil,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := websub.ParseLinkHeader(tc.input, base)
			if len(got) != len(tc.want) {
				t.Fatalf("got %d links, want %d: %+v", len(got), len(tc.want), got)
			}
			for i := range got {
				if got[i].URL != tc.want[i].URL {
					t.Errorf("link %d URL = %q, want %q", i, got[i].URL, tc.want[i].URL)
				}
				if !slices.Equal(got[i].Rels, tc.want[i].Rels) {
					t.Errorf("link %d rels = %v, want %v", i, got[i].Rels, tc.want[i].Rels)
				}
			}
		})
	}
}

func TestLinkHasRel(t *testing.T) {
	t.Parallel()

	l := websub.Link{URL: "https://example.com/", Rels: []string{"self", "hub"}}
	if !l.HasRel("hub") {
		t.Error("HasRel(hub) = false")
	}
	if l.HasRel("alternate") {
		t.Error("HasRel(alternate) = true")
	}
}

func TestDiscoverLinkHeaders(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", `<https://hub.example.com/>; rel="hub"`)
		w.Header().Add("Link", `<https://backup.example.com/>; rel="hub"`)
		w.Header().Add("Link", `<https://example.com/canonical>; rel="self"`)
		w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
		w.Write([]byte("<feed/>"))
	}))
	t.Cleanup(server.Close)

	d, err := websub.Discover(internal.TestContext(t), server.URL)
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Topic != "https://example.com/canonical" {
		t.Errorf("topic = %q", d.Topic)
	}
	if d.Hub() != "https://hub.example.com/" {
		t.Errorf("hub = %q, want the first advertised hub", d.Hub())
	}
	if len(d.Hubs) != 2 {
		t.Errorf("hubs = %v, want both", d.Hubs)
	}
	if d.ContentType != "application/atom+xml" {
		t.Errorf("content type = %q, want the media type without parameters", d.ContentType)
	}
}

func TestDiscoverFallsBackToRequestURLAsTopic(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", `<https://hub.example.com/>; rel="hub"`)
	}))
	t.Cleanup(server.Close)

	d, err := websub.Discover(internal.TestContext(t), server.URL+"/feed")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if d.Topic != server.URL+"/feed" {
		t.Errorf("topic = %q, want the URL discovery finished at", d.Topic)
	}
}

func TestDiscoverResolvesAgainstFinalURLAfterRedirect(t *testing.T) {
	t.Parallel()

	mux := http.NewServeMux()
	server := httptest.NewServer(mux)
	t.Cleanup(server.Close)

	mux.HandleFunc("/old", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/new/feed", http.StatusMovedPermanently)
	})
	mux.HandleFunc("/new/feed", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", `<../hub>; rel="hub"`)
	})

	d, err := websub.Discover(internal.TestContext(t), server.URL+"/old")
	if err != nil {
		t.Fatalf("Discover: %v", err)
	}
	if want := server.URL + "/hub"; d.Hub() != want {
		t.Errorf("hub = %q, want %q", d.Hub(), want)
	}
	if want := server.URL + "/new/feed"; d.Topic != want {
		t.Errorf("topic = %q, want %q", d.Topic, want)
	}
}

func TestDiscoverNoHub(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Add("Link", `<https://example.com/feed>; rel="self"`)
	}))
	t.Cleanup(server.Close)

	if _, err := websub.Discover(internal.TestContext(t), server.URL); !errors.Is(err, websub.ErrDiscoveryFailed) {
		t.Fatalf("err = %v, want ErrDiscoveryFailed", err)
	}
}

func TestDiscoverErrorStatus(t *testing.T) {
	t.Parallel()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "gone", http.StatusGone)
	}))
	t.Cleanup(server.Close)

	if _, err := websub.Discover(internal.TestContext(t), server.URL); !errors.Is(err, websub.ErrDiscoveryFailed) {
		t.Fatalf("err = %v, want ErrDiscoveryFailed", err)
	}
}

func TestDiscoverUnreachable(t *testing.T) {
	t.Parallel()

	if _, err := websub.Discover(internal.TestContext(t), "http://127.0.0.1:1/nothing"); !errors.Is(err, websub.ErrDiscoveryFailed) {
		t.Fatalf("err = %v, want ErrDiscoveryFailed", err)
	}
	if _, err := websub.Discover(internal.TestContext(t), "://not a url"); !errors.Is(err, websub.ErrDiscoveryFailed) {
		t.Fatalf("err = %v, want ErrDiscoveryFailed", err)
	}
}
