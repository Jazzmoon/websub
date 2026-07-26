package conformance

import (
	"bytes"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/Jazzmoon/websub"
)

// RunPassthrough checks that a router preserves the request and response
// details this protocol depends on.
//
// The full suite in [Run] already covers these indirectly, but a failure
// there is hard to read. These cases fail with the exact byte, header, or
// status that went missing, which is what you want when a framework's
// request translation is the suspect.
func RunPassthrough(t *testing.T, cfg Config) {
	t.Helper()

	cases := map[string]func(t *testing.T, url string, probe *probeHandler){
		"request body arrives byte for byte":  passthroughBody,
		"repeated Link headers stay separate": passthroughRequestLinks,
		"the signature header survives":       passthroughSignature,
		"query parameters survive encoding":   passthroughQuery,
		"the response status is preserved":    passthroughStatus,
		"response headers are preserved":      passthroughResponseHeaders,
	}

	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			probe := &probeHandler{}
			run(t, cfg.serve(t, probe), probe)
		})
	}
}

// probeHandler records what reached it and answers however the caller asks.
type probeHandler struct {
	method  string
	path    string
	query   url.Values
	headers http.Header
	body    []byte
}

func (p *probeHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	p.method = r.Method
	p.path = r.URL.Path
	p.query = r.URL.Query()
	p.headers = r.Header.Clone()
	p.body, _ = io.ReadAll(r.Body)

	// The response mirrors what the request asked for, so the same probe
	// covers both directions.
	if status := p.query.Get("respond"); status != "" {
		switch status {
		case "404":
			w.WriteHeader(http.StatusNotFound)
		case "413":
			w.WriteHeader(http.StatusRequestEntityTooLarge)
		default:
			w.WriteHeader(http.StatusAccepted)
		}
		return
	}
	if p.query.Get("headers") != "" {
		w.Header().Add("Link", `<https://hub.example.com/>; rel="hub"`)
		w.Header().Add("Link", `<https://example.com/feed>; rel="self"`)
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.Write([]byte("echoed"))
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// passthroughBody covers the detail signature verification rests on: the
// bytes the hub signed have to be the bytes the handler hashes. A framework
// that re-encodes, trims, or buffers differently breaks every signed
// delivery.
func passthroughBody(t *testing.T, server string, probe *probeHandler) {
	body := make([]byte, 512)
	for i := range body {
		body[i] = byte(i)
	}

	resp, err := http.Post(server+"/websub/abc", "application/octet-stream", bytes.NewReader(body))
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	if !bytes.Equal(probe.body, body) {
		t.Errorf("body arrived as %d bytes, want the %d sent", len(probe.body), len(body))
	}
	if probe.method != http.MethodPost {
		t.Errorf("method = %q, want POST", probe.method)
	}
	if !strings.HasSuffix(probe.path, "/websub/abc") {
		t.Errorf("path = %q, want it to end in /websub/abc", probe.path)
	}
}

// passthroughRequestLinks covers discovery, which reads several Link headers
// off one response. A router that folds them into one comma separated value,
// or keeps only the last, breaks hub discovery.
func passthroughRequestLinks(t *testing.T, server string, probe *probeHandler) {
	req, err := http.NewRequest(http.MethodPost, server+"/websub/abc", strings.NewReader("content"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Add("Link", `<https://hub.example.com/>; rel="hub"`)
	req.Header.Add("Link", `<https://example.com/feed>; rel="self"`)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	got := probe.headers.Values("Link")
	if len(got) != 2 {
		t.Fatalf("got %d Link headers, want 2: %q", len(got), got)
	}

	base, err := url.Parse(server)
	if err != nil {
		t.Fatal(err)
	}
	links := websub.ParseLinkHeader(got, base)
	if len(links) != 2 || !links[0].HasRel("hub") || !links[1].HasRel("self") {
		t.Errorf("links parsed as %+v", links)
	}
}

func passthroughSignature(t *testing.T, server string, probe *probeHandler) {
	signature, err := websub.Sign(websub.SHA256, "secret", []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}

	req, err := http.NewRequest(http.MethodPost, server+"/websub/abc", strings.NewReader("payload"))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(websub.SignatureHeader, signature)
	req.Header.Set("Content-Type", "text/plain")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	if got := probe.headers.Get(websub.SignatureHeader); got != signature {
		t.Errorf("%s = %q, want %q", websub.SignatureHeader, got, signature)
	}
	// The signature and the body have to survive together, or verification
	// fails for reasons that have nothing to do with the hub.
	if err := websub.Verify(probe.headers.Get(websub.SignatureHeader), "secret", probe.body); err != nil {
		t.Errorf("the delivered body no longer matches its signature: %v", err)
	}
}

// passthroughQuery covers verification of intent, where the challenge has to
// be echoed exactly and can hold anything the hub chose.
func passthroughQuery(t *testing.T, server string, probe *probeHandler) {
	challenge := "a b+c&d=e/f?g#h%20i"
	q := url.Values{
		"hub.mode":          {"subscribe"},
		"hub.topic":         {"https://example.com/feed?x=1&y=2"},
		"hub.challenge":     {challenge},
		"hub.lease_seconds": {"3600"},
	}

	resp, err := http.Get(server + "/websub/abc?" + q.Encode())
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()

	for name, want := range q {
		if got := probe.query.Get(name); got != want[0] {
			t.Errorf("%s = %q, want %q", name, got, want[0])
		}
	}
}

func passthroughStatus(t *testing.T, server string, probe *probeHandler) {
	// A subscriber declines a verification request with 404, and a hub
	// answers 202. A router that rewrites either breaks the handshake.
	for _, tc := range []struct {
		param string
		want  int
	}{
		{"404", http.StatusNotFound},
		{"413", http.StatusRequestEntityTooLarge},
		{"202", http.StatusAccepted},
	} {
		resp, err := http.Get(server + "/websub/abc?respond=" + tc.param)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != tc.want {
			t.Errorf("status = %d, want %d", resp.StatusCode, tc.want)
		}
	}
}

// passthroughResponseHeaders covers the publisher side, where discovery
// depends on repeated Link headers reaching the subscriber intact.
func passthroughResponseHeaders(t *testing.T, server string, probe *probeHandler) {
	resp, err := http.Get(server + "/feed?headers=1")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()

	got := resp.Header.Values("Link")
	want := []string{
		`<https://hub.example.com/>; rel="hub"`,
		`<https://example.com/feed>; rel="self"`,
	}
	if !slices.Equal(got, want) {
		t.Errorf("Link headers = %q, want %q", got, want)
	}
	if ct := resp.Header.Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") {
		t.Errorf("content type = %q, want it preserved", ct)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "echoed" {
		t.Errorf("body = %q, want echoed", body)
	}
}
