package options_test

import (
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
	"github.com/Jazzmoon/websub/tests/internal"
)

// WithHTTPClient and WithUserAgent apply to all three roles.
func TestClientAndUserAgentOptions(t *testing.T) {
	t.Parallel()

	for name, send := range map[string]func(t *testing.T, opts ...websub.Option) error{
		"hub": func(t *testing.T, opts ...websub.Option) error {
			var hubOpts []websub.HubOption
			for _, o := range opts {
				hubOpts = append(hubOpts, o)
			}
			hub, err := websub.NewHub("https://hub.example", hubOpts...)
			if err != nil {
				return err
			}
			return hub.Publish(internal.TestContext(t), "https://example.com/feed", "", nil)
		},
		"subscriber": func(t *testing.T, opts ...websub.Option) error {
			var subOpts []websub.SubscriberOption
			for _, o := range opts {
				subOpts = append(subOpts, o)
			}
			sub, err := websub.NewSubscriber("https://sub.example/cb/", subOpts...)
			if err != nil {
				return err
			}
			t.Cleanup(func() { sub.Close() })
			_, err = sub.Subscribe(internal.TestContext(t), "https://example.com/feed", websub.WithHub("https://hub.example"))
			return err
		},
		"publisher": func(t *testing.T, opts ...websub.Option) error {
			pubOpts := []websub.PublisherOption{websub.WithHubs("https://hub.example")}
			for _, o := range opts {
				pubOpts = append(pubOpts, o)
			}
			publisher, err := websub.NewPublisher("https://example.com", pubOpts...)
			if err != nil {
				return err
			}
			return publisher.Publish(internal.TestContext(t), "/feed", "", nil)
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var agent atomic.Value
			err := send(t, websub.WithHTTPClient(answering(http.StatusAccepted, &agent)), websub.WithUserAgent("probe/1"))
			if err != nil {
				t.Fatal(err)
			}
			if got := agent.Load(); got != "probe/1" {
				t.Errorf("User-Agent = %v", got)
			}
		})
	}
}

func TestWithLogger(t *testing.T) {
	t.Parallel()

	var logs syncBuffer
	var agent atomic.Value
	sub, err := websub.NewSubscriber("http://sub.example/cb/",
		websub.WithLogger(slog.New(slog.NewTextHandler(&logs, nil))),
		websub.WithHTTPClient(answering(http.StatusAccepted, &agent)))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { sub.Close() })
	if _, err := sub.Subscribe(internal.TestContext(t), "https://example.com/feed",
		websub.WithHub("https://hub.example"), websub.WithSecret("s")); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "plain HTTP callback") {
		t.Errorf("no warning about the secret in %q", logs.String())
	}
}

func TestDeliveryConcurrencyIsCapped(t *testing.T) {
	t.Parallel()

	const limit, subscribers = 2, 8
	var inFlight, most atomic.Int32
	callback := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		now := inFlight.Add(1)
		for old := most.Load(); now > old && !most.CompareAndSwap(old, now); old = most.Load() {
		}
		time.Sleep(20 * time.Millisecond)
		inFlight.Add(-1)
	}))
	t.Cleanup(callback.Close)

	store := websub.NewMemoryStore()
	for _, id := range strings.Fields("a b c d e f g h") {
		err := store.Save(internal.TestContext(t), websub.Subscription{
			Topic: "https://example.com/feed", Callback: callback.URL + "/" + id, State: websub.StateActive,
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	hub, err := websub.NewHub("https://hub.example", websub.WithStore(store), websub.WithDeliveryConcurrency(limit))
	if err != nil {
		t.Fatal(err)
	}
	if err := hub.Publish(internal.TestContext(t), "https://example.com/feed", "text/plain", []byte("x")); err != nil {
		t.Fatal(err)
	}
	if got := most.Load(); got != limit {
		t.Errorf("%d subscribers: %d deliveries at once, want %d", subscribers, got, limit)
	}
}
