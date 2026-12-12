package market

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Priority says who is waiting for a call.
type Priority int

const (
	// Interactive is a call a user is waiting on, such as a backtest.
	Interactive Priority = iota
	// Background is a refresh nobody is waiting on. It leaves a reserve of
	// the minute's credits for interactive calls.
	Background
)

// Credits meters Twelve Data calls against the plan's per-minute limit. The
// count lives in Postgres, so the API, the engine and the daily worker share
// one budget.
type Credits struct {
	pool    *pgxpool.Pool
	limit   int
	reserve int
	// untilNextMinute is how long to wait for a fresh minute.
	untilNextMinute func() time.Duration
}

// NewCredits returns a meter allowing limit calls a minute, of which reserve
// are kept back from background callers.
func NewCredits(pool *pgxpool.Pool, limit, reserve int) *Credits {
	return &Credits{pool: pool, limit: limit, reserve: reserve, untilNextMinute: func() time.Duration {
		now := time.Now()
		return now.Truncate(time.Minute).Add(time.Minute).Sub(now) + 200*time.Millisecond
	}}
}

const takeCreditSQL = `
INSERT INTO api_credits (minute, used) VALUES (date_trunc('minute', now()), 1)
ON CONFLICT (minute) DO UPDATE SET used = api_credits.used + 1 WHERE api_credits.used < $1
RETURNING used`

// Acquire takes one credit, waiting for the next minute when this one has
// none left for the caller's priority.
func (c *Credits) Acquire(ctx context.Context, priority Priority) error {
	ceiling := c.limit
	if priority == Background {
		ceiling -= c.reserve
	}
	for {
		var used int
		err := c.pool.QueryRow(ctx, takeCreditSQL, ceiling).Scan(&used)
		if err == nil {
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("credits: acquire: %w", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(c.untilNextMinute()):
		}
	}
}

// Exhausted records that the API refused a call for lack of credits: the
// rest of this minute is treated as spent, so every process waits for the
// next one instead of retrying.
func (c *Credits) Exhausted(ctx context.Context) error {
	_, err := c.pool.Exec(ctx, `
		INSERT INTO api_credits (minute, used) VALUES (date_trunc('minute', now()), $1)
		ON CONFLICT (minute) DO UPDATE SET used = GREATEST(api_credits.used, $1)`, c.limit)
	if err != nil {
		return fmt.Errorf("credits: mark exhausted: %w", err)
	}
	return nil
}
