package hub_test

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

// What the hub answers to each shape of request, before any verification.
func TestHubRequestValidation(t *testing.T) {
	t.Parallel()

	const form = "application/x-www-form-urlencoded"
	subscribe := func(change ...string) string {
		v := url.Values{
			"hub.mode":     {"subscribe"},
			"hub.topic":    {"https://example.com/feed"},
			"hub.callback": {"http://127.0.0.1:1/cb"},
		}
		for i := 0; i+1 < len(change); i += 2 {
			if change[i+1] == "" {
				v.Del(change[i])
				continue
			}
			v.Set(change[i], change[i+1])
		}
		return v.Encode()
	}
	self := http.Header{"Link": {`<https://example.com/feed>; rel="self"`}}

	for _, tc := range []struct {
		name, method, contentType, body string
		header                          http.Header
		mode                            websub.Mode
		want                            int
	}{
		{name: "valid", body: subscribe(), want: 202},
		{name: "GET", method: http.MethodGet, want: 405},
		{name: "no mode", body: subscribe("hub.mode", ""), want: 400},
		{name: "unknown mode", body: subscribe("hub.mode", "resubscribe"), want: 400},
		{name: "no topic", body: subscribe("hub.topic", ""), want: 400},
		{name: "no callback", body: subscribe("hub.callback", ""), want: 400},
		{name: "relative callback", body: subscribe("hub.callback", "/cb"), want: 400},
		{name: "relative topic", body: subscribe("hub.topic", "feed"), want: 400},
		{name: "ftp callback", body: subscribe("hub.callback", "ftp://example.com/cb"), want: 400},
		{name: "secret at the cap", body: subscribe("hub.secret", strings.Repeat("s", websub.MaxSecretLength)), want: 202},
		{name: "secret over the cap", body: subscribe("hub.secret", strings.Repeat("s", websub.MaxSecretLength+1)), want: 400},
		{name: "lease not a number", body: subscribe("hub.lease_seconds", "soon"), want: 400},
		{name: "negative lease", body: subscribe("hub.lease_seconds", "-1"), want: 400},
		{name: "zero lease, WebSub", body: subscribe("hub.lease_seconds", "0"), want: 400},
		{name: "zero lease, PuSH 0.4", body: subscribe("hub.lease_seconds", "0"), mode: websub.ModePuSH04, want: 202},
		{name: "ping without a topic", body: "hub.mode=publish", want: 400},
		{name: "ping with a relative topic", body: "hub.mode=publish&hub.url=feed", want: 400},
		{name: "content without rel=self", contentType: "text/plain", body: "x", want: 400},
		{name: "content with rel=self", contentType: "text/plain", body: "x", header: self, want: 202},
		{name: "content too large", contentType: "text/plain", body: strings.Repeat("x", 65), header: self, want: 413},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()

			hub := newTestServerHub(t, websub.WithMode(tc.mode), websub.WithMaxBodySize(64))
			server := httptest.NewServer(hub)
			t.Cleanup(server.Close)

			method, contentType := tc.method, tc.contentType
			if method == "" {
				method = http.MethodPost
			}
			if contentType == "" {
				contentType = form
			}
			req, err := http.NewRequestWithContext(internal.TestContext(t), method, server.URL, strings.NewReader(tc.body))
			if err != nil {
				t.Fatal(err)
			}
			for k, v := range tc.header {
				req.Header[k] = v
			}
			req.Header.Set("Content-Type", contentType)
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.want {
				body, _ := io.ReadAll(resp.Body)
				t.Errorf("status = %d, want %d: %s", resp.StatusCode, tc.want, body)
			}
			if tc.want == http.StatusMethodNotAllowed && resp.Header.Get("Allow") != "POST" {
				t.Errorf("Allow = %q", resp.Header.Get("Allow"))
			}
		})
	}
}
