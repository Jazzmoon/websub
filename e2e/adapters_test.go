package e2e

import (
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/gofiber/fiber/v2"
	"github.com/labstack/echo/v4"

	"github.com/Jazzmoon/websub"
	websubecho "github.com/Jazzmoon/websub/adapter/echo"
	websubfiber "github.com/Jazzmoon/websub/adapter/fiber"
	websubgin "github.com/Jazzmoon/websub/adapter/gin"
	"github.com/Jazzmoon/websub/websubtest"
)

// Hub and subscriber are mounted in one router each way the adapters offer,
// and a signed publish has to make the round trip.
func TestRouterAdapters(t *testing.T) {
	gin.SetMode(gin.TestMode)

	routers := map[string]func(t *testing.T, hub, sub http.Handler, listener net.Listener){
		"gin": func(t *testing.T, hub, sub http.Handler, listener net.Listener) {
			r := gin.New()
			r.Any("/hub", websubgin.Handler(hub))
			r.Any("/cb/*callback", websubgin.Handler(sub))
			serve(t, listener, r)
		},
		"echo": func(t *testing.T, hub, sub http.Handler, listener net.Listener) {
			e := echo.New()
			e.Any("/hub", websubecho.Handler(hub))
			e.Any("/cb/*", websubecho.Handler(sub))
			serve(t, listener, e)
		},
		"fiber": func(t *testing.T, hub, sub http.Handler, listener net.Listener) {
			app := fiber.New(fiber.Config{DisableStartupMessage: true})
			app.All("/hub", websubfiber.Handler(hub))
			app.All("/cb/*", websubfiber.Handler(sub))
			go app.Listener(listener)
			t.Cleanup(func() { app.Shutdown() })
		},
	}

	for name, mount := range routers {
		t.Run(name, func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			base := "http://" + listener.Addr().String()
			hub, err := websub.NewHub(base + "/hub")
			if err != nil {
				t.Fatal(err)
			}
			sub, err := websub.NewSubscriber(base + "/cb/")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { sub.Close() })
			box := &inbox{}
			sub.OnNotify(func(_ *websub.Subscription, _ string, body []byte) {
				box.mu.Lock()
				defer box.mu.Unlock()
				box.items = append(box.items, string(body))
			})
			mount(t, hub, sub, listener)

			f := startFeed(t, base+"/hub")
			subscribe(t, sub, hub, f)
			f.publish(t, "through "+name)
			deliveredOnce(t, box, "through "+name)
		})
	}
}

func serve(t *testing.T, listener net.Listener, h http.Handler) {
	server := &httptest.Server{Listener: listener, Config: &http.Server{Handler: h}}
	server.Start()
	t.Cleanup(server.Close)
}

// websubtest is what users test their own subscribers with, so it has to work
// with a real one.
func TestWebsubtestFakes(t *testing.T) {
	hub := websubtest.NewHub(t)
	publisher := websubtest.NewPublisher(t, hub, "text/plain", "one")
	box := &inbox{}
	sub := startSubscriber(t, newSwappable(t), box)
	pending, err := sub.Subscribe(ctx(t), publisher.URL())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Await(ctx(t), pending); err != nil {
		t.Fatal(err)
	}
	hub.Settle(t)
	publisher.Publish(t)
	deliveredOnce(t, box, "one")

	denying := websubtest.NewHub(t, websubtest.DenyAll("no"))
	refused, err := sub.Subscribe(ctx(t), websubtest.NewPublisher(t, denying, "text/plain", "x").URL())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sub.Await(ctx(t), refused); err == nil {
		t.Error("DenyAll let a subscription through")
	}
}
