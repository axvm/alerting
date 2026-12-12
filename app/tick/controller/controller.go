// Package controller serves the eval ticks endpoint.
package controller

import (
	"crypto/subtle"
	"errors"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"

	"alertengine/app/platform/httpserver"
	"alertengine/app/tick/service"
)

const maxBodyBytes = 32 << 20

// Controller maps the eval ticks endpoint onto the tick service.
type Controller struct {
	service *service.Service
	token   string
}

// New returns a controller that accepts requests carrying token. With an
// empty token the endpoint is open: nothing is checked.
func New(svc *service.Service, token string) *Controller {
	return &Controller{service: svc, token: token}
}

// Register adds the eval ticks route to router.
func (c *Controller) Register(router gin.IRouter) {
	router.POST("/eval/ticks", c.handlers(c.submit)...)
}

// handlers puts the token check in front of handler when a token is set.
func (c *Controller) handlers(handler gin.HandlerFunc) []gin.HandlerFunc {
	if c.token == "" {
		return []gin.HandlerFunc{handler}
	}
	return []gin.HandlerFunc{c.authorize, handler}
}

func (c *Controller) authorize(ctx *gin.Context) {
	header := ctx.GetHeader("Authorization")
	token, isBearer := strings.CutPrefix(header, "Bearer ")
	switch {
	case header == "":
		httpserver.Error(ctx, http.StatusUnauthorized, "missing Authorization header; send Authorization: Bearer <token>")
	case !isBearer:
		httpserver.Error(ctx, http.StatusUnauthorized, "Authorization must be: Bearer <token>")
	case subtle.ConstantTimeCompare([]byte(token), []byte(c.token)) != 1:
		httpserver.Error(ctx, http.StatusUnauthorized, "the bearer token is not valid for this endpoint")
	}
}

func (c *Controller) submit(ctx *gin.Context) {
	body, ok := httpserver.ReadBody(ctx, maxBodyBytes)
	if !ok {
		return
	}
	accepted, err := c.service.Submit(ctx.Request.Context(), body)
	var invalid *service.ValidationError
	switch {
	case errors.As(err, &invalid):
		httpserver.Error(ctx, http.StatusBadRequest, invalid.Reason)
	case errors.Is(err, service.ErrNotConfirmed):
		httpserver.Error(ctx, http.StatusServiceUnavailable, err.Error())
	case err != nil:
		httpserver.Internal(ctx, err)
	default:
		ctx.JSON(http.StatusOK, gin.H{"accepted": accepted})
	}
}
