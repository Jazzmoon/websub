// Package websubgin mounts websub handlers on a [gin] router.
//
// The three websub types are ordinary [net/http.Handler] values, so this
// adapter is one call to gin's own wrapper. There is no protocol logic here,
// and there should never be any.
//
//	sub, err := websub.NewSubscriber("https://example.com/websub/")
//	r := gin.Default()
//	r.Any("/websub/*callback", websubgin.Handler(sub))
//
// Note the wildcard. Each subscription gets its own callback below the URL
// the subscriber was built with, so the route must match a prefix rather
// than one exact path. A hub serves a single URL and needs no wildcard:
//
//	r.POST("/hub", websubgin.Handler(hub))
//
// A publisher advertises its hub through response headers rather than
// serving a route of its own, so wrap whatever already serves the topic:
//
//	r.GET("/feed", websubgin.Handler(publisher.Middleware("/feed", feed)))
//
// [gin]: https://github.com/gin-gonic/gin
package websubgin

import (
	"net/http"

	"github.com/gin-gonic/gin"
)

// Handler adapts a websub handler, meaning a websub.Subscriber,
// websub.Publisher middleware, or websub.Hub, for use as a
// [gin.HandlerFunc].
func Handler(h http.Handler) gin.HandlerFunc {
	return gin.WrapH(h)
}
