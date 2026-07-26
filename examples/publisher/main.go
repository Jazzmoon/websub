// Command publisher serves a feed that advertises a hub, and tells that hub
// whenever the feed changes.
//
//	go run ./publisher -base https://example.com -hub https://hub.example.org/
//
// POST to /publish to change the feed and notify the hub:
//
//	curl -X POST --data 'a new entry' http://localhost:8081/publish
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"log"
	"log/slog"
	"net/http"
	"os"
	"sync"
	"time"

	"github.com/Jazzmoon/websub"
)

func main() {
	var (
		addr = flag.String("addr", ":8081", "address to listen on")
		base = flag.String("base", "http://localhost:8081", "public base URL of this server")
		hub  = flag.String("hub", "", "hub URL to advertise and notify")
	)
	flag.Parse()

	if *hub == "" {
		flag.Usage()
		log.Fatal("-hub is required")
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))

	pub, err := websub.NewPublisher(*base, websub.WithHubs(*hub), websub.WithLogger(logger))
	if err != nil {
		log.Fatal(err)
	}

	feed := &feed{body: entry("the first entry")}

	mux := http.NewServeMux()
	// Middleware attaches the discovery headers, a rel=hub for the hub and
	// a rel=self for the canonical topic URL, to whatever already serves the
	// content. That is all a subscriber needs to find the hub.
	mux.Handle("/feed", pub.Middleware("/feed", feed))

	mux.HandleFunc("/publish", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", "POST")
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		feed.set(entry(string(body)))

		// An empty body means a ping: the hub fetches /feed itself and
		// distributes whatever it finds. Pass a content type and body
		// instead to hand the hub the content directly.
		ctx, cancel := context.WithTimeout(r.Context(), 30*time.Second)
		defer cancel()

		if err := pub.Publish(ctx, "/feed", "", nil); err != nil {
			logger.Error("publishing", "err", err)
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		logger.Info("published", "topic", pub.TopicURL("/feed"))
		w.WriteHeader(http.StatusAccepted)
	})

	logger.Info("listening", "addr", *addr, "topic", pub.TopicURL("/feed"), "hub", *hub)
	log.Fatal(http.ListenAndServe(*addr, mux))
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
