package hub_test

import (
	"context"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

type notification struct {
	topic       string
	contentType string
	body        string
}

// newTestServerHub returns a Hub mounted on its own server, told its own
// URL, with retries off so failures surface immediately.
func newTestServerHub(t *testing.T, opts ...websub.HubOption) *websub.Hub {
	t.Helper()

	// The hub has to be told its own URL, so the listener is opened first
	// and the handler attached before the server starts serving.
	server := httptest.NewUnstartedServer(nil)
	t.Cleanup(server.Close)

	opts = append([]websub.HubOption{websub.WithDeliveryRetry(1, 0)}, opts...)
	hub, err := websub.NewHub("http://"+server.Listener.Addr().String(), opts...)
	if err != nil {
		t.Fatalf("NewHub: %v", err)
	}
	server.Config.Handler = hub
	server.Start()

	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if err := hub.Shutdown(ctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
	})
	return hub
}
