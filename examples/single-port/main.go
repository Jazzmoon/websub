// Command single-port runs a subscriber, a publisher, and a hub together in
// one process on one port, so the whole protocol can be watched end to end
// without any of it leaving the machine.
//
//	go run ./single-port
//
// Then publish something:
//
//	curl -X POST --data 'hello' http://localhost:8080/publish
//
// The log shows the whole exchange: discovery, the subscription request, the
// hub verifying intent, the publisher's ping, the hub fetching the topic,
// and the signed delivery arriving back at the subscriber.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"time"

	"github.com/Jazzmoon/websub"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "address to listen on")
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))

	// The hub, the publisher, and the subscriber all have to be told the URL
	// they are reachable at, so the listener opens before any of them is
	// built.
	listener, err := net.Listen("tcp", *addr)
	if err != nil {
		log.Fatal(err)
	}
	base := "http://" + listener.Addr().String()

	hub, err := websub.NewHub(base+"/hub", websub.WithLogger(logger))
	if err != nil {
		log.Fatal(err)
	}

	pub, err := websub.NewPublisher(base, websub.WithHubs(hub.URL()), websub.WithLogger(logger))
	if err != nil {
		log.Fatal(err)
	}

	sub, err := websub.NewSubscriber(base+"/websub/", websub.WithLogger(logger))
	if err != nil {
		log.Fatal(err)
	}
	defer sub.Close()

	received := make(chan struct{}, 1)
	sub.OnNotify(func(s *websub.Subscription, contentType string, body []byte) {
		fmt.Printf("\n--- delivered from %s (%s) ---\n%s\n", s.Topic, contentType, body)
		select {
		case received <- struct{}{}:
		default:
		}
	})

	feed := &feed{body: entry("the first entry")}

	mux := http.NewServeMux()
	mux.Handle("/hub", hub)
	mux.Handle("/feed", pub.Middleware("/feed", feed))
	// A trailing slash pattern, because each subscription gets its own
	// callback below this prefix.
	mux.Handle("/websub/", sub)
	mux.HandleFunc("/publish", func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if len(body) == 0 {
			body = []byte("an update at " + time.Now().Format(time.TimeOnly))
		}
		feed.set(entry(string(body)))

		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()
		if err := pub.Publish(ctx, "/feed", "", nil); err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		w.WriteHeader(http.StatusAccepted)
	})

	server := &http.Server{Handler: mux}
	go func() {
		if err := server.Serve(listener); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	// Subscribe to our own feed. Discovery reads the Link headers the
	// publisher's middleware attached, finds the hub, and subscribes there.
	pending, err := sub.Subscribe(ctx, base+"/feed", websub.WithSecret("an-example-secret"))
	if err != nil {
		log.Fatalf("subscribing: %v", err)
	}
	active, err := sub.Await(ctx, pending)
	if err != nil {
		log.Fatalf("hub did not confirm: %v", err)
	}
	logger.Info("subscribed", "topic", active.Topic, "hub", active.Hub, "expires", active.ExpiresAt)

	fmt.Printf("\nready. publish with:\n  curl -X POST --data 'hello' %s/publish\n\n", base)

	<-ctx.Done()
	stop()

	shutdown, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	server.Shutdown(shutdown)
	hub.Shutdown(shutdown)
}

type feed struct {
	mu   sync.RWMutex
	body string
}

func (f *feed) set(body string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.body = body
}

func (f *feed) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	f.mu.RLock()
	body := f.body
	f.mu.RUnlock()

	w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
	io.WriteString(w, body)
}

func entry(text string) string {
	return fmt.Sprintf(`<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom">
  <title>An example feed</title>
  <updated>%s</updated>
  <entry><title>%s</title></entry>
</feed>
`, time.Now().UTC().Format(time.RFC3339), text)
}
