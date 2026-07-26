// Command subscriber subscribes to a topic and prints what arrives.
//
// It needs a callback URL that the hub can actually reach, so run it behind
// a tunnel or on a host with a public address:
//
//	go run ./subscriber \
//		-callback https://example.com/websub/ \
//		-topic https://example.org/feed.atom
//
// To try it without exposing anything, run the single-port example instead,
// which wires a subscriber, hub, and publisher together on localhost.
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
		addr     = flag.String("addr", ":8080", "address to listen on")
		callback = flag.String("callback", "", "public callback URL, the prefix hubs deliver to")
		topic    = flag.String("topic", "", "topic URL to subscribe to")
		secret   = flag.String("secret", "", "shared secret, so deliveries are signed")
		lease    = flag.Duration("lease", 0, "lease to request, zero to let the hub decide")
	)
	flag.Parse()

	if *callback == "" || *topic == "" {
		flag.Usage()
		log.Fatal("both -callback and -topic are required")
	}

	logger := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))

	sub, err := websub.NewSubscriber(*callback, websub.WithLogger(logger))
	if err != nil {
		log.Fatal(err)
	}
	defer sub.Close()

	sub.OnNotify(func(s *websub.Subscription, contentType string, body []byte) {
		logger.Info("content received", "topic", s.Topic, "type", contentType, "bytes", len(body))
		os.Stdout.Write(body)
		os.Stdout.WriteString("\n")
	})

	// Each subscription gets its own callback below the prefix, so the
	// handler is mounted on the prefix rather than on an exact path.
	prefix := pathOf(*callback)
	mux := http.NewServeMux()
	mux.Handle(prefix, sub)

	server := &http.Server{Addr: *addr, Handler: mux}
	go func() {
		logger.Info("listening", "addr", *addr, "callback", *callback)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatal(err)
		}
	}()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()

	var opts []websub.SubscribeOption
	if *secret != "" {
		opts = append(opts, websub.WithSecret(*secret))
	}
	if *lease > 0 {
		opts = append(opts, websub.WithLease(*lease))
	}

	// Subscribe discovers the topic's hub, then asks it to subscribe. The
	// hub verifies out of band by calling back, which the handler above
	// answers, so the server has to be listening first.
	pending, err := sub.Subscribe(ctx, *topic, opts...)
	if err != nil {
		log.Fatalf("subscribing: %v", err)
	}
	logger.Info("subscription requested", "hub", pending.Hub, "topic", pending.Topic)

	active, err := sub.Await(ctx, pending)
	if err != nil {
		log.Fatalf("hub did not confirm: %v", err)
	}
	logger.Info("subscribed", "topic", active.Topic, "expires", active.ExpiresAt)

	<-ctx.Done()
	stop()

	// Unsubscribing is polite but optional; the lease would lapse anyway.
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := sub.Unsubscribe(shutdown, active); err != nil {
		logger.Warn("unsubscribing", "err", err)
	} else if _, err := sub.Await(shutdown, active); err != nil {
		logger.Warn("waiting for the hub to confirm", "err", err)
	}
	server.Shutdown(shutdown)
}

// pathOf returns the mount path for a callback URL, which is everything
// after the host.
func pathOf(callback string) string {
	if i := strings.Index(callback, "://"); i >= 0 {
		callback = callback[i+3:]
	}
	if i := strings.Index(callback, "/"); i >= 0 {
		return callback[i:]
	}
	return "/"
}
