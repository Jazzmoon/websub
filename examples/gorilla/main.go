// Command gorilla shows that gorilla/mux needs no adapter.
//
// gorilla/mux routes to an http.Handler, which is what every websub type
// already is, so there is nothing to wrap and no package to install. That is
// why this is an example rather than an adapter/gorilla module.
//
//	go run ./gorilla
package main

import (
	"log"
	"net/http"

	"github.com/gorilla/mux"

	"github.com/Jazzmoon/websub"
)

func main() {
	sub, err := websub.NewSubscriber("http://localhost:8080/websub/")
	if err != nil {
		log.Fatal(err)
	}
	defer sub.Close()

	sub.OnNotify(func(s *websub.Subscription, contentType string, body []byte) {
		log.Printf("%s published %d bytes of %s", s.Topic, len(body), contentType)
	})

	hub, err := websub.NewHub("http://localhost:8080/hub")
	if err != nil {
		log.Fatal(err)
	}

	pub, err := websub.NewPublisher("http://localhost:8080",
		websub.WithHubs(hub.URL()))
	if err != nil {
		log.Fatal(err)
	}

	r := mux.NewRouter()

	// A prefix for the subscriber, because each subscription gets its own
	// callback below the URL it was built with.
	r.PathPrefix("/websub/").Handler(sub)

	// The hub serves one exact URL.
	r.Handle("/hub", hub)

	// The publisher serves no route of its own. It wraps whatever already
	// serves the topic, to attach the discovery headers.
	r.Handle("/feed", pub.Middleware("/feed", http.HandlerFunc(feed)))

	log.Println("listening on http://localhost:8080")
	log.Fatal(http.ListenAndServe(":8080", r))
}

func feed(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/atom+xml; charset=utf-8")
	w.Write([]byte(`<?xml version="1.0" encoding="utf-8"?>
<feed xmlns="http://www.w3.org/2005/Atom"><title>An example feed</title></feed>
`))
}
