// Package repository reads alerts from Postgres. Alerts are written by the
// engine, in the transaction that records the firing.
package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Alert is one firing of a rule on a symbol.
type Alert struct {
	AlertID     string
	RuleID      string
	Symbol      string
	TriggeredAt time.Time
	DetectedAt  time.Time
	Values      json.RawMessage
}

// Repository reads alerts.
type Repository struct {
	pool *pgxpool.Pool
}

// New returns a repository backed by pool.
func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// List returns up to limit of the user's alerts detected at or after since,
// oldest first.
func (r *Repository) List(ctx context.Context, userID string, since time.Time, limit int) ([]Alert, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT alert_id, rule_id, symbol, triggered_at, detected_at, "values"
		FROM alerts
		WHERE user_id = $1 AND detected_at >= $2
		ORDER BY detected_at, id
		LIMIT $3`, userID, since, limit)
	if err != nil {
		return nil, fmt.Errorf("alerts: list: %w", err)
	}
	alerts, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Alert, error) {
		var a Alert
		var values []byte
		err := row.Scan(&a.AlertID, &a.RuleID, &a.Symbol, &a.TriggeredAt, &a.DetectedAt, &values)
		a.Values = values
		return a, err
	})
	if err != nil {
		return nil, fmt.Errorf("alerts: list: %w", err)
	}
	return alerts, nil
}
