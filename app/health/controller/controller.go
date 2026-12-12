// Package controller serves the liveness and readiness endpoints.
package controller

import (
	"context"
	"net/http"
	"time"

	"github.com/gin-gonic/gin"
)

const pingTimeout = 2 * time.Second

// Pinger is a dependency whose reachability decides readiness.
type Pinger interface {
	Ping(ctx context.Context) error
}

// Controller reports whether the process is up and its dependencies answer.
type Controller struct {
	dependencies map[string]Pinger
}

// New returns a controller that checks the named dependencies.
func New(dependencies map[string]Pinger) *Controller {
	return &Controller{dependencies: dependencies}
}

// Register adds the health routes to router.
func (c *Controller) Register(router gin.IRouter) {
	router.GET("/healthz", c.live)
	router.GET("/readyz", c.ready)
}

func (c *Controller) live(ctx *gin.Context) {
	ctx.JSON(http.StatusOK, gin.H{"status": "ok"})
}

func (c *Controller) ready(ctx *gin.Context) {
	pingCtx, cancel := context.WithTimeout(ctx.Request.Context(), pingTimeout)
	defer cancel()

	checks := make(map[string]string, len(c.dependencies))
	status := http.StatusOK
	for name, dependency := range c.dependencies {
		if err := dependency.Ping(pingCtx); err != nil {
			checks[name] = err.Error()
			status = http.StatusServiceUnavailable
			continue
		}
		checks[name] = "ok"
	}

	if status != http.StatusOK {
		ctx.JSON(status, gin.H{"error": "a dependency is not reachable", "checks": checks})
		return
	}
	ctx.JSON(status, gin.H{"status": "ok", "checks": checks})
}
