// Package controller serves the rules endpoints.
package controller

import (
	"encoding/json"
	"errors"
	"net/http"

	"github.com/gin-gonic/gin"

	"alertengine/app/platform/httpserver"
	"alertengine/app/rule"
	"alertengine/app/rule/service"
)

const maxBodyBytes = 1 << 20

// Controller maps HTTP requests onto the rule service.
type Controller struct {
	service *service.Service
}

// New returns a rules controller.
func New(svc *service.Service) *Controller {
	return &Controller{service: svc}
}

// Register adds the rules routes to router.
func (c *Controller) Register(router gin.IRouter) {
	router.POST("/users/:user_id/rules", c.create)
	router.GET("/users/:user_id/rules", c.list)
	router.DELETE("/users/:user_id/rules/:rule_id", c.delete)
}

type ruleJSON struct {
	RuleID    string          `json:"rule_id"`
	Name      string          `json:"name"`
	Symbols   []string        `json:"symbols"`
	Condition json.RawMessage `json:"condition"`
}

func (c *Controller) create(ctx *gin.Context) {
	body, ok := httpserver.ReadBody(ctx, maxBodyBytes)
	if !ok {
		return
	}
	rl, err := c.service.Create(ctx.Request.Context(), ctx.Param("user_id"), body)
	var invalid *service.ValidationError
	switch {
	case errors.As(err, &invalid):
		httpserver.Error(ctx, http.StatusBadRequest, invalid.Reason)
	case errors.Is(err, service.ErrSymbolCheckFailed):
		httpserver.Error(ctx, http.StatusServiceUnavailable, "a symbol with an exchange could not be checked with the market right now, try again")
	case err != nil:
		httpserver.Internal(ctx, err)
	default:
		ctx.JSON(http.StatusCreated, gin.H{"rule_id": rl.ID})
	}
}

func (c *Controller) list(ctx *gin.Context) {
	rules, err := c.service.List(ctx.Request.Context(), ctx.Param("user_id"))
	if err != nil {
		httpserver.Internal(ctx, err)
		return
	}
	out := make([]ruleJSON, 0, len(rules))
	for _, rl := range rules {
		out = append(out, toJSON(rl))
	}
	ctx.JSON(http.StatusOK, gin.H{"rules": out})
}

func (c *Controller) delete(ctx *gin.Context) {
	err := c.service.Delete(ctx.Request.Context(), ctx.Param("user_id"), ctx.Param("rule_id"))
	switch {
	case errors.Is(err, service.ErrNotFound):
		httpserver.Error(ctx, http.StatusNotFound, "this user has no rule "+ctx.Param("rule_id"))
	case err != nil:
		httpserver.Internal(ctx, err)
	default:
		ctx.Status(http.StatusNoContent)
	}
}

func toJSON(rl rule.Rule) ruleJSON {
	return ruleJSON{RuleID: rl.ID, Name: rl.Name, Symbols: rl.Symbols, Condition: rl.Condition}
}
