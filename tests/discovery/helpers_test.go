package discovery_test

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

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
