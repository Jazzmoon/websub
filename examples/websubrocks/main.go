// Command websubrocks puts all three roles behind one public URL so they can be
// run through https://websub.rocks.
//
// Expose it over https with a tunnel, then tell it the public URL:
//
//	go run ./websubrocks -public https://something.example
//
// What to give the test suite:
//
//	hub tests        <public>/hub
//	publisher test   <public>/topic, then type "publish" once it has subscribed
//	subscriber tests nothing; type or paste each test's topic URL here
//
// Commands are read from the terminal rather than over HTTP, so that nothing on
// the public URL can make this program subscribe anywhere. The hub only serves
// websub.rocks and this program's own topic, and refuses content posted
// directly. Stop it when you are done.
package main

import (
	"bufio"
	"context"
	"crypto/rand"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Jazzmoon/websub"
)

const suite = "https://websub.rocks/"

func main() {
	addr := flag.String("addr", "127.0.0.1:8080", "address to listen on")
	public := flag.String("public", "", "public https URL that reaches this program")
	flag.Parse()
	if *public == "" {
		fmt.Fprintln(os.Stderr, "-public is required")
		os.Exit(2)
	}
	if err := run(*addr, strings.TrimSuffix(*public, "/")); err != nil {
		slog.Error("stopped", "err", err)
		os.Exit(1)
	}
}

func run(addr, public string) error {
	log := slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelDebug}))
	topicURL, hubURL := public+"/topic", public+"/hub"
	allowed := func(topic string) bool {
		return strings.HasPrefix(topic, suite) || topic == topicURL
	}

	hub, err := websub.NewHub(hubURL, websub.WithLogger(log))
	if err != nil {
		return err
	}
	hub.AddValidator(func(s *websub.HubSubscription) (bool, string) {
		return allowed(s.Topic), "this hub only serves websub.rocks tests"
	})

	sub, err := websub.NewSubscriber(public+"/sub/", websub.WithLogger(log))
	if err != nil {
		return err
	}
	defer sub.Close()
	sub.OnNotify(func(s *websub.Subscription, contentType string, body []byte) {
		log.Info("NOTIFIED: content accepted", "topic", s.Topic, "type", contentType, "bytes", len(body))
	})

	publisher, err := websub.NewPublisher(public, websub.WithHubs(hubURL), websub.WithLogger(log))
	if err != nil {
		return err
	}

	var version atomic.Int64
	topic := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		fmt.Fprintf(w, "version %d\n", version.Load())
	})

	mux := http.NewServeMux()
	mux.Handle("/hub", guard(hub, allowed))
	mux.Handle("/sub/", sub)
	mux.Handle("/topic", publisher.Middleware(topicURL, topic))
	server := &http.Server{Addr: addr, Handler: logged(log, mux), ReadHeaderTimeout: 10 * time.Second}

	failed := make(chan error, 1)
	go func() { failed <- server.ListenAndServe() }()

	// The secret is what tests 101, 301, and 302 are about.
	secret := rand.Text()
	lines := make(chan string)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(os.Stdin)
		for scanner.Scan() {
			lines <- strings.TrimSpace(scanner.Text())
		}
		if err := scanner.Err(); err != nil {
			log.Error("reading commands", "err", err)
		}
	}()

	fmt.Printf("hub: %s\ntopic: %s\nPaste a test's topic URL to subscribe, \"publish\", or \"quit\".\n", hubURL, topicURL)
	for {
		select {
		case err := <-failed:
			return err
		case line, ok := <-lines:
			switch {
			case !ok || line == "quit":
				return nil
			case line == "":
			case line == "publish":
				version.Add(1)
				if err := publisher.Publish(context.Background(), topicURL, "", nil); err != nil {
					log.Error("publish", "err", err)
				}
			default:
				ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
				pending, err := sub.Subscribe(ctx, line, websub.WithSecret(secret))
				if err == nil {
					_, err = sub.Await(ctx, pending)
				}
				cancel()
				if err != nil {
					// Test 205 is meant to end up here.
					log.Error("subscribe", "topic", line, "err", err)
					continue
				}
				log.Info("SUBSCRIBED", "topic", pending.Topic, "hub", pending.Hub)
			}
		}
	}
}

// guard closes what a hub leaves open to anyone, since this one is public:
// content posted directly, and pings for topics that are not part of the tests.
func guard(hub http.Handler, allowed func(string) bool) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/x-www-form-urlencoded") {
			http.Error(w, "form requests only", http.StatusForbidden)
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
		if err := r.ParseForm(); err != nil {
			http.Error(w, "bad form", http.StatusBadRequest)
			return
		}
		if r.PostForm.Get("hub.mode") == "publish" {
			// The hub reads hub.url first and hub.topic second.
			topic := r.PostForm.Get("hub.url")
			if topic == "" {
				topic = r.PostForm.Get("hub.topic")
			}
			if !allowed(topic) {
				http.Error(w, "topic not served here", http.StatusForbidden)
				return
			}
		}
		hub.ServeHTTP(w, r)
	})
}

// logged prints every request with the status it got, which is most of the
// evidence a test run leaves on this side.
func logged(log *slog.Logger, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &recorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		log.Info("request", "method", r.Method, "path", r.URL.Path, "status", rec.status)
	})
}

type recorder struct {
	http.ResponseWriter
	status int
}

func (r *recorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}
