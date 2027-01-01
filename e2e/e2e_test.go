package e2e

import (
	"bytes"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/Jazzmoon/websub"
)

// env is one hub and one publisher, with stores from one backend.
type env struct {
	b                  backend
	hubAt, subAt       *swappable
	hubStore, subStore websub.SubscriptionStore
	hub                *websub.Hub
	feed               *feed
	box                *inbox
}

func newEnv(t *testing.T, b backend, opts ...websub.HubOption) *env {
	t.Helper()
	e := &env{b: b, hubAt: newSwappable(t), subAt: newSwappable(t), box: &inbox{}}
	e.hubStore, e.subStore = b.open(t), b.open(t)
	e.hub = startHub(t, e.hubAt, e.hubStore, opts...)
	e.feed = startFeed(t, e.hubAt.URL)
	return e
}

func (e *env) subscriber(t *testing.T, opts ...websub.SubscriberOption) *websub.Subscriber {
	t.Helper()
	return startSubscriber(t, e.subAt, e.box, append([]websub.SubscriberOption{websub.WithStore(e.subStore)}, opts...)...)
}

var short = websub.WithLeaseBounds(2*time.Second, 2*time.Second)

var scenarios = map[string]func(t *testing.T, b backend){
	"publish reaches every subscriber once": func(t *testing.T, b backend) {
		e := newEnv(t, b)
		boxes := []*inbox{{}, {}, {}}
		for _, box := range boxes {
			subscribe(t, startSubscriber(t, newSwappable(t), box), e.hub, e.feed)
		}
		e.feed.publish(t, "news")
		for _, box := range boxes {
			deliveredOnce(t, box, "news")
			if box.types[0] != "text/plain" {
				t.Errorf("content type = %q", box.types[0])
			}
		}
	},

	"content posted directly arrives byte for byte": func(t *testing.T, b backend) {
		e := newEnv(t, b)
		subscribe(t, e.subscriber(t), e.hub, e.feed)
		body := bytes.Repeat([]byte{0, 1, 2, 0xff, '\n'}, 200_000)
		if err := e.feed.publisher.Publish(ctx(t), e.feed.url, "application/octet-stream", body); err != nil {
			t.Fatal(err)
		}
		deliveredOnce(t, e.box, string(body))
	},

	"unsubscribe stops delivery": func(t *testing.T, b backend) {
		e := newEnv(t, b)
		sub := e.subscriber(t)
		active := subscribe(t, sub, e.hub, e.feed)
		if err := sub.Unsubscribe(ctx(t), active); err != nil {
			t.Fatal(err)
		}
		if _, err := sub.Await(ctx(t), active); err != nil {
			t.Fatal(err)
		}
		eventually(t, "the hub to drop it", func() bool { return !atHub(t, e.hub, e.feed, active.Callback) })
		eventually(t, "the subscriber store to drop it", func() bool {
			_, err := e.subStore.Get(ctx(t), active.Topic, active.Callback)
			return errors.Is(err, websub.ErrUnknownSubscription)
		})
		e.feed.publish(t, "after")
		time.Sleep(500 * time.Millisecond)
		if n := e.box.count("after"); n != 0 {
			t.Errorf("delivered %d times after unsubscribing", n)
		}
	},

	"a denial reaches the caller": func(t *testing.T, b backend) {
		e := newEnv(t, b)
		e.hub.AddValidator(func(*websub.HubSubscription) (bool, string) { return false, "not you" })
		sub := e.subscriber(t)
		pending, err := sub.Subscribe(ctx(t), e.feed.url)
		if err != nil {
			t.Fatal(err)
		}
		_, err = sub.Await(ctx(t), pending)
		var denial *websub.DenialError
		if !errors.As(err, &denial) || denial.Reason != "not you" {
			t.Fatalf("Await = %v, want the denial", err)
		}
	},

	"renewal outlasts several leases": func(t *testing.T, b backend) {
		e := newEnv(t, b, short)
		subscribe(t, e.subscriber(t), e.hub, e.feed)
		time.Sleep(5 * time.Second)
		e.feed.publish(t, "much later")
		deliveredOnce(t, e.box, "much later")
	},

	"subscriber restart keeps receiving": func(t *testing.T, b backend) {
		e := newEnv(t, b)
		first := e.subscriber(t)
		active := subscribe(t, first, e.hub, e.feed)
		first.Close()
		second := e.subscriber(t)
		if subs := second.Subscriptions(); len(subs) != 1 || subs[0].Callback != active.Callback {
			t.Fatalf("loaded %+v", subs)
		}
		e.feed.publish(t, "after restart")
		deliveredOnce(t, e.box, "after restart")
	},

	"subscriber restart after the lease ran out": func(t *testing.T, b backend) {
		e := newEnv(t, b, short)
		first := e.subscriber(t)
		active := subscribe(t, first, e.hub, e.feed)
		first.Close()
		e.subAt.down.Store(true)
		time.Sleep(3 * time.Second)
		e.subAt.down.Store(false)

		second := e.subscriber(t, websub.WithRateLimit(10))
		eventually(t, "it to be active again", func() bool {
			s := second.Subscriptions()
			return len(s) == 1 && s[0].State == websub.StateActive
		})
		eventually(t, "the hub to hold it", func() bool { return atHub(t, e.hub, e.feed, active.Callback) })
		e.feed.publish(t, "resumed")
		deliveredOnce(t, e.box, "resumed")
	},

	"hub outage longer than the lease": func(t *testing.T, b backend) {
		e := newEnv(t, b, short)
		sub := e.subscriber(t)
		active := subscribe(t, sub, e.hub, e.feed)
		e.hubAt.down.Store(true)
		eventually(t, "the lease to lapse", func() bool { return sub.Subscriptions()[0].State == websub.StatePending })
		e.hubAt.down.Store(false)
		eventually(t, "it to recover", func() bool { return sub.Subscriptions()[0].State == websub.StateActive })
		eventually(t, "the hub to hold it again", func() bool { return atHub(t, e.hub, e.feed, active.Callback) })
		e.feed.publish(t, "recovered")
		deliveredOnce(t, e.box, "recovered")
	},

	"a failing subscriber is retried": func(t *testing.T, b backend) {
		e := newEnv(t, b)
		subscribe(t, e.subscriber(t), e.hub, e.feed)
		e.subAt.down.Store(true)
		e.feed.publish(t, "retried")
		time.Sleep(200 * time.Millisecond)
		e.subAt.down.Store(false)
		deliveredOnce(t, e.box, "retried")
	},

	"a restarted hub delivers to existing subscribers": func(t *testing.T, b backend) {
		e := newEnv(t, b)
		subscribe(t, e.subscriber(t), e.hub, e.feed)
		if err := e.hub.Shutdown(ctx(t)); err != nil {
			t.Fatal(err)
		}
		startHub(t, e.hubAt, e.hubStore)
		e.feed.publish(t, "new hub")
		deliveredOnce(t, e.box, "new hub")
	},

	"a second hub instance serves the first's subscriptions": func(t *testing.T, b backend) {
		e := newEnv(t, b)
		subscribe(t, e.subscriber(t), e.hub, e.feed)
		other := newSwappable(t)
		// Same store and same public URL, as behind a load balancer.
		second, err := websub.NewHub(e.hubAt.URL, websub.WithStore(e.hubStore))
		if err != nil {
			t.Fatal(err)
		}
		other.serve(second)
		if err := second.Publish(ctx(t), e.feed.url, "text/plain", []byte("from the second")); err != nil {
			t.Fatal(err)
		}
		deliveredOnce(t, e.box, "from the second")
	},

	"a permanent PuSH 0.4 subscription survives restart": func(t *testing.T, b backend) {
		e := newEnv(t, b, websub.WithMode(websub.ModePuSH04))
		mode := websub.WithMode(websub.ModePuSH04)
		first := e.subscriber(t, mode)
		subscribe(t, first, e.hub, e.feed)
		first.Close()
		if n := len(e.subscriber(t, mode).Subscriptions()); n != 1 {
			t.Fatalf("loaded %d subscriptions, want 1", n)
		}
		e.feed.publish(t, "forever")
		deliveredOnce(t, e.box, "forever")
	},

	"many subscriptions": func(t *testing.T, b backend) {
		const count = 200
		e := newEnv(t, b)
		first := e.subscriber(t)
		for i := range count {
			if _, err := first.Subscribe(ctx(t), e.feed.url, websub.WithSecret(fmt.Sprint(i))); err != nil {
				t.Fatal(err)
			}
		}
		held := func() int {
			subs, err := e.hub.Subscriptions(ctx(t), e.feed.url)
			if err != nil {
				t.Fatal(err)
			}
			return len(subs)
		}
		active := func(s *websub.Subscriber) (n int) {
			for _, sub := range s.Subscriptions() {
				if sub.State == websub.StateActive {
					n++
				}
			}
			return n
		}
		eventually(t, "all to be active", func() bool { return held() == count && active(first) == count })
		time.Sleep(time.Second)
		first.Close()

		second := e.subscriber(t)
		if n := active(second); n != count {
			t.Fatalf("restart loaded %d active, want %d", n, count)
		}
		e.feed.publish(t, "to all")
		eventually(t, "every delivery", func() bool { return e.box.count("to all") == count })
	},
}

func TestEndToEnd(t *testing.T) {
	for _, b := range backends {
		t.Run(b.name, func(t *testing.T) {
			b.open(t) // skips here, once, if the backend is unavailable
			for scenario, run := range scenarios {
				t.Run(scenario, func(t *testing.T) {
					t.Parallel()
					run(t, b)
				})
			}
		})
	}
}
