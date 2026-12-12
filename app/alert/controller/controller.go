// Package controller serves the alerts endpoint.
package controller

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/app/alert/repository"
	"alertengine/app/event"
	"alertengine/app/platform/httpserver"
)

const (
	defaultLimit = 1000
	maxLimit     = 10000
)

// Lister reads a user's alerts.
type Lister interface {
	List(ctx context.Context, userID string, since time.Time, limit int) ([]repository.Alert, error)
}

// Controller maps HTTP requests onto the alert store.
type Controller struct {
	alerts Lister
}

// New returns an alerts controller.
func New(alerts Lister) *Controller {
	return &Controller{alerts: alerts}
}

// Register adds the alerts route to router.
func (c *Controller) Register(router gin.IRouter) {
	router.GET("/users/:user_id/alerts", c.list)
}

type alertJSON struct {
	AlertID     string          `json:"alert_id"`
	RuleID      string          `json:"rule_id"`
	Symbol      string          `json:"symbol"`
	TriggeredAt string          `json:"triggered_at"`
	DetectedAt  string          `json:"detected_at"`
	Values      json.RawMessage `json:"values"`
}

func (c *Controller) list(ctx *gin.Context) {
	var since time.Time
	if raw := ctx.Query("since"); raw != "" {
		parsed, err := time.Parse(time.RFC3339Nano, raw)
		if err != nil {
			httpserver.Error(ctx, http.StatusBadRequest, "since: must be an RFC 3339 time such as 2026-12-12T15:00:00Z, got "+strconv.Quote(raw))
			return
		}
		since = parsed
	}

	limit := defaultLimit
	if raw := ctx.Query("limit"); raw != "" {
		parsed, err := strconv.Atoi(raw)
		if err != nil || parsed < 1 || parsed > maxLimit {
			httpserver.Error(ctx, http.StatusBadRequest, "limit: must be an integer from 1 to "+strconv.Itoa(maxLimit))
			return
		}
		limit = parsed
	}

	alerts, err := c.alerts.List(ctx.Request.Context(), ctx.Param("user_id"), since, limit)
	if err != nil {
		httpserver.Internal(ctx, err)
		return
	}
	out := make([]alertJSON, 0, len(alerts))
	for _, a := range alerts {
		out = append(out, alertJSON{
			AlertID: a.AlertID, RuleID: a.RuleID, Symbol: a.Symbol,
			TriggeredAt: event.FormatTime(a.TriggeredAt), DetectedAt: event.FormatTime(a.DetectedAt),
			Values: a.Values,
		})
	}
	ctx.JSON(http.StatusOK, gin.H{"alerts": out})
}
