// Package controller serves the web UI: one self-contained page that talks to
// the API on the same origin.
package controller

import (
	_ "embed" // the page is compiled into the binary
	"net/http"

	"github.com/gin-gonic/gin"
)

//go:embed index.html
var page []byte

// contentSecurityPolicy lets the page run its own inline style and script and
// call the API it was served from, and nothing else.
const contentSecurityPolicy = "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; " +
	"connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; frame-ancestors 'none'"

// Controller serves the page.
type Controller struct{}

// New returns a UI controller.
func New() *Controller {
	return &Controller{}
}

// Register adds the UI route to router.
func (c *Controller) Register(router gin.IRouter) {
	router.GET("/", c.index)
}

func (c *Controller) index(ctx *gin.Context) {
	ctx.Header("Cache-Control", "no-cache")
	ctx.Header("Content-Security-Policy", contentSecurityPolicy)
	ctx.Header("X-Content-Type-Options", "nosniff")
	ctx.Data(http.StatusOK, "text/html; charset=utf-8", page)
}
