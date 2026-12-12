// Package repository tells the stream which symbols it must follow.
package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"alertengine/app/event"
)

// Repository reads the symbols of stream rules.
type Repository struct {
	pool *pgxpool.Pool
}

// New returns a repository backed by pool.
func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// StreamSymbols returns every symbol that has at least one stream rule,
// leaving out EVAL: symbols, which never come from the market.
func (r *Repository) StreamSymbols(ctx context.Context) ([]string, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT DISTINCT st.symbol
		FROM rule_state st JOIN rules r USING (rule_id)
		WHERE r.stream AND NOT starts_with(st.symbol, $1)`, event.EvalPrefix)
	if err != nil {
		return nil, fmt.Errorf("stream symbols: %w", err)
	}
	symbols, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("stream symbols: %w", err)
	}
	return symbols, nil
}
