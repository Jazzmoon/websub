package tests

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync/atomic"
	"testing"

	"github.com/Jazzmoon/websub"
)

// A subscription whose renewals keep being refused must end with its lease.
func TestRefusedRenewalsExpireSubscription(t *testing.T) {
	t.Parallel()

	ctx := testContext(t)
	var requests atomic.Int32
	hub := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) > 1 {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		q := url.Values{"hub.mode": {"subscribe"}, "hub.topic": {r.FormValue("hub.topic")}, "hub.challenge": {"c"}, "hub.lease_seconds": {"1"}}
		target := r.FormValue("hub.callback") + "?" + q.Encode()
		w.WriteHeader(http.StatusAccepted)
		go func() {
			if resp, err := http.Get(target); err == nil {
				resp.Body.Close()
			}
		}()
	}))
	t.Cleanup(hub.Close)
	sub, _ := newTestSubscriber(t, nil)
	t.Cleanup(func() { sub.Close() })

	if _, err := subscribeAndAwait(ctx, sub, "https://example.com/feed", websub.WithHub(hub.URL)); err != nil {
		t.Fatalf("subscribe: %v", err)
	}
	waitFor(t, "the subscription to expire", func() bool { return sub.Subscriptions()[0].State == websub.StateExpired })
}
