// Package controller serves the backtest endpoint.
package controller

import (
	"errors"
	"net/http"
	"strconv"

	"github.com/gin-gonic/gin"

	"alertengine/app/daily/service"
	"alertengine/app/market"
	"alertengine/app/platform/httpserver"
)

const (
	defaultDays = 30
	maxDays     = 400
)

// Controller maps the backtest endpoint onto the daily service.
type Controller struct {
	service *service.Service
}

// New returns a backtest controller.
func New(svc *service.Service) *Controller {
	return &Controller{service: svc}
}

// Register adds the backtest route to router.
func (c *Controller) Register(router gin.IRouter) {
	router.GET("/users/:user_id/rules/:rule_id/backtest", c.backtest)
}

type alertJSON struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	Values      map[string]float64 `json:"values"`
}

func (c *Controller) backtest(ctx *gin.Context) {
	days := defaultDays
	if raw := ctx.Query("days"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > maxDays {
			httpserver.Error(ctx, http.StatusBadRequest, "days: must be an integer from 1 to "+strconv.Itoa(maxDays)+", got "+strconv.Quote(raw))
			return
		}
		days = parsed
	}

	alerts, err := c.service.Backtest(ctx.Request.Context(), ctx.Param("user_id"), ctx.Param("rule_id"), days)
	switch {
	case errors.Is(err, service.ErrRuleNotFound):
		httpserver.Error(ctx, http.StatusNotFound, "this user has no rule "+ctx.Param("rule_id"))
	case errors.Is(err, service.ErrNotDaily):
		httpserver.Error(ctx, http.StatusBadRequest, err.Error())
	case errors.Is(err, market.ErrNoAPIKey):
		httpserver.Error(ctx, http.StatusServiceUnavailable, err.Error())
	case market.IsRequestError(err):
		httpserver.Error(ctx, http.StatusBadRequest, "market data refused the request: "+err.Error())
	case err != nil:
		_ = ctx.Error(err)
		httpserver.Error(ctx, http.StatusBadGateway, "market data is unavailable right now, try again")
	default:
		out := make([]alertJSON, 0, len(alerts))
		for _, a := range alerts {
			out = append(out, alertJSON{Symbol: a.Symbol, TriggeredAt: a.Date.Format("2006-01-02"), Values: a.Values})
		}
		ctx.JSON(http.StatusOK, gin.H{"alerts": out})
	}
}
