// Package repository caches closed daily candles in Postgres.
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"alertengine/app/market"
)

// Repository reads and writes the daily candle cache.
type Repository struct {
	pool *pgxpool.Pool
}

// New returns a repository backed by pool.
func New(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// FetchedAt returns when the symbol's candles were last refreshed; ok is
// false if they never were.
func (r *Repository) FetchedAt(ctx context.Context, symbol string) (at time.Time, ok bool, err error) {
	err = r.pool.QueryRow(ctx, `SELECT fetched_at FROM daily_fetches WHERE symbol = $1`, symbol).Scan(&at)
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("daily candles: fetched at: %w", err)
	}
	return at, true, nil
}

// Candles returns the symbol's cached candles, oldest first.
func (r *Repository) Candles(ctx context.Context, symbol string) ([]market.Candle, error) {
	rows, err := r.pool.Query(ctx, `SELECT day, close FROM daily_candles WHERE symbol = $1 ORDER BY day`, symbol)
	if err != nil {
		return nil, fmt.Errorf("daily candles: read: %w", err)
	}
	candles, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (market.Candle, error) {
		var c market.Candle
		err := row.Scan(&c.Start, &c.Close)
		return c, err
	})
	if err != nil {
		return nil, fmt.Errorf("daily candles: read: %w", err)
	}
	return candles, nil
}

// Save replaces what the cache holds for the given days and records the
// refresh time, in one transaction.
func (r *Repository) Save(ctx context.Context, symbol string, candles []market.Candle, fetchedAt time.Time) error {
	days := make([]time.Time, len(candles))
	closes := make([]float64, len(candles))
	for i, c := range candles {
		days[i], closes[i] = c.Start, c.Close
	}
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO daily_candles (symbol, day, close)
			SELECT $1, d, c FROM unnest($2::date[], $3::double precision[]) AS t(d, c)
			ON CONFLICT (symbol, day) DO UPDATE SET close = EXCLUDED.close`, symbol, days, closes)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO daily_fetches (symbol, fetched_at) VALUES ($1, $2)
			ON CONFLICT (symbol) DO UPDATE SET fetched_at = EXCLUDED.fetched_at`, symbol, fetchedAt)
		return err
	})
	if err != nil {
		return fmt.Errorf("daily candles: save: %w", err)
	}
	return nil
}

// Fundamentals returns the cached response of an endpoint for the symbol and
// when it was fetched; ok is false if it never was.
func (r *Repository) Fundamentals(ctx context.Context, symbol, endpoint string) (body []byte, fetchedAt time.Time, ok bool, err error) {
	err = r.pool.QueryRow(ctx, `SELECT body, fetched_at FROM fundamentals WHERE symbol = $1 AND endpoint = $2`, symbol, endpoint).
		Scan(&body, &fetchedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, time.Time{}, false, nil
	}
	if err != nil {
		return nil, time.Time{}, false, fmt.Errorf("fundamentals: read: %w", err)
	}
	return body, fetchedAt, true, nil
}

// SaveFundamentals stores an endpoint's response for the symbol.
func (r *Repository) SaveFundamentals(ctx context.Context, symbol, endpoint string, body []byte, fetchedAt time.Time) error {
	_, err := r.pool.Exec(ctx, `
		INSERT INTO fundamentals (symbol, endpoint, body, fetched_at) VALUES ($1, $2, $3, $4)
		ON CONFLICT (symbol, endpoint) DO UPDATE SET body = EXCLUDED.body, fetched_at = EXCLUDED.fetched_at`,
		symbol, endpoint, body, fetchedAt)
	if err != nil {
		return fmt.Errorf("fundamentals: save: %w", err)
	}
	return nil
}
