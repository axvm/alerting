// Package repository stores rules in Postgres.
package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"alertengine/app/rule"
)

// Repository reads and writes rules.
type Repository struct {
	pool *pgxpool.Pool
}

// New returns a repository backed by pool.
func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Create stores the rule and an inactive state row for each of its symbols.
func (r *Repository) Create(ctx context.Context, rl rule.Rule) error {
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx,
			`INSERT INTO rules (rule_id, user_id, name, symbols, condition, stream) VALUES ($1, $2, $3, $4, $5, $6)`,
			rl.ID, rl.UserID, rl.Name, rl.Symbols, []byte(rl.Condition), rl.Stream)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO rule_state (rule_id, symbol) SELECT $1, unnest($2::text[])`, rl.ID, rl.Symbols)
		return err
	})
	if err != nil {
		return fmt.Errorf("rules: create: %w", err)
	}
	return nil
}

// List returns the user's rules, oldest first.
func (r *Repository) List(ctx context.Context, userID string) ([]rule.Rule, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT rule_id, user_id, name, symbols, condition, stream FROM rules WHERE user_id = $1 ORDER BY created_at, rule_id`, userID)
	if err != nil {
		return nil, fmt.Errorf("rules: list: %w", err)
	}
	rules, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (rule.Rule, error) {
		var rl rule.Rule
		var condition []byte
		err := row.Scan(&rl.ID, &rl.UserID, &rl.Name, &rl.Symbols, &condition, &rl.Stream)
		rl.Condition = condition
		return rl, err
	})
	if err != nil {
		return nil, fmt.Errorf("rules: list: %w", err)
	}
	return rules, nil
}

// Get returns the user's rule; found is false when the user has no such rule.
func (r *Repository) Get(ctx context.Context, userID, ruleID string) (rl rule.Rule, found bool, err error) {
	var condition []byte
	err = r.pool.QueryRow(ctx,
		`SELECT rule_id, user_id, name, symbols, condition, stream FROM rules WHERE rule_id = $1 AND user_id = $2`, ruleID, userID).
		Scan(&rl.ID, &rl.UserID, &rl.Name, &rl.Symbols, &condition, &rl.Stream)
	if errors.Is(err, pgx.ErrNoRows) {
		return rule.Rule{}, false, nil
	}
	if err != nil {
		return rule.Rule{}, false, fmt.Errorf("rules: get: %w", err)
	}
	rl.Condition = condition
	return rl, true, nil
}

// Delete removes the user's rule with its state and returns the symbols it
// was attached to. found is false when the user has no such rule.
func (r *Repository) Delete(ctx context.Context, userID, ruleID string) (symbols []string, found bool, err error) {
	err = r.pool.QueryRow(ctx,
		`DELETE FROM rules WHERE rule_id = $1 AND user_id = $2 RETURNING symbols`, ruleID, userID).Scan(&symbols)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("rules: delete: %w", err)
	}
	return symbols, true, nil
}
