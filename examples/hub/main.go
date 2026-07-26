// Command hub runs a WebSub hub.
//
//	go run ./hub -url http://localhost:8082/hub
//
// By default it keeps subscriptions in memory and serves any topic. Both are
// fine for trying it out and wrong for a deployment: use a storage backend
// from storage/*, and add a validator that decides which topics this hub is
// willing to serve. An open hub will be used to relay someone else's
// content.
package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"time"

	"github.com/Jazzmoon/websub"
)

func main() {
	var (
		addr     = flag.String("addr", ":8082", "address to listen on")
		hubURL   = flag.String("url", "http://localhost:8082/hub", "public URL of this hub")
		allow    = flag.String("allow", "", "only serve topics with this prefix, empty to serve any")
		minLease = flag.Duration("min-lease", websub.DefaultMinLease, "shortest lease to grant")
		maxLease = flag.Duration("max-lease", websub.DefaultMaxLease, "longest lease to grant")
	)
	flag.Parse()

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))

	hub, err := websub.NewHub(*hubURL,
		websub.WithLogger(logger),
		websub.WithLeaseBounds(*minLease, *maxLease),
		websub.WithHooks(websub.Hooks{
			OnSubscribe:   func(s websub.HubSubscription) { logger.Info("subscribed", "topic", s.Topic) },
			OnUnsubscribe: func(s websub.HubSubscription) { logger.Info("unsubscribed", "topic", s.Topic) },
			OnPublish:     func(topic string) { logger.Info("publishing", "topic", topic) },
			OnDeliveryFailure: func(s websub.HubSubscription, err error) {
				logger.Warn("delivery failed", "callback", s.Callback, "err", err)
			},
		}),
	)
	if err != nil {
		log.Fatal(err)
	}

	// Only this hub's operator knows which topics it is prepared to serve.
	// The library cannot guess, so it asks.
	if *allow != "" {
		hub.AddValidator(func(sub *websub.HubSubscription) (bool, string) {
			if strings.HasPrefix(sub.Topic, *allow) {
				return true, ""
			}
			return false, "this hub only serves topics under " + *allow
		})
	}

	mux := http.NewServeMux()
	mux.Handle(pathOf(*hubURL), hub)

	server := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		logger.Info("listening", "addr", *addr, "hub", *hubURL)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	<-ctx.Done()
	stop()

	// Stop accepting requests first, then wait for the verification and
	// delivery work already in flight.
	shutdown, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	if err := server.Shutdown(shutdown); err != nil {
		logger.Warn("shutting down the server", "err", err)
	}
	if err := hub.Shutdown(shutdown); err != nil {
		logger.Warn("waiting for in-flight work", "err", err)
	}
}

func pathOf(hubURL string) string {
	if i := strings.Index(hubURL, "://"); i >= 0 {
		hubURL = hubURL[i+3:]
	}
	if i := strings.Index(hubURL, "/"); i >= 0 {
		return hubURL[i:]
	}
	return "/"
}
