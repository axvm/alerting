// Package repository reads the outcome the engine records for an eval ticks
// request.
package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Repository reads eval batch outcomes.
type Repository struct {
	pool *pgxpool.Pool
}

// New returns a repository backed by pool.
func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Result returns the outcome of the batch once the engine has committed it.
// found is false until then. rejection is the engine's reason for refusing
// the batch, empty when it was applied.
func (r *Repository) Result(ctx context.Context, batchID string) (accepted int, rejection string, found bool, err error) {
	var reason *string
	err = r.pool.QueryRow(ctx, `SELECT accepted, error FROM eval_batches WHERE batch_id = $1`, batchID).Scan(&accepted, &reason)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, "", false, nil
	}
	if err != nil {
		return 0, "", false, fmt.Errorf("eval batches: result: %w", err)
	}
	if reason != nil {
		rejection = *reason
	}
	return accepted, rejection, true, nil
}
