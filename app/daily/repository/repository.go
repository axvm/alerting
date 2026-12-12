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

// Save replaces what the cache holds for the given days, oldest first, and
// records the refresh time, in one transaction.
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
		var lastDay *time.Time
		if len(days) > 0 {
			lastDay = &days[len(days)-1]
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO daily_fetches (symbol, fetched_at, last_day) VALUES ($1, $2, $3)
			ON CONFLICT (symbol) DO UPDATE SET fetched_at = EXCLUDED.fetched_at,
				last_day = COALESCE(EXCLUDED.last_day, daily_fetches.last_day)`, symbol, fetchedAt, lastDay)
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

// Rule is a daily rule as the worker needs it.
type Rule struct {
	ID        string
	Symbols   []string
	Condition []byte
}

// DailyRules returns every daily rule.
func (r *Repository) DailyRules(ctx context.Context) ([]Rule, error) {
	rows, err := r.pool.Query(ctx, `SELECT rule_id, symbols, condition FROM rules WHERE NOT stream`)
	if err != nil {
		return nil, fmt.Errorf("daily rules: %w", err)
	}
	rules, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Rule, error) {
		var rl Rule
		err := row.Scan(&rl.ID, &rl.Symbols, &rl.Condition)
		return rl, err
	})
	if err != nil {
		return nil, fmt.Errorf("daily rules: %w", err)
	}
	return rules, nil
}

// StaleSymbols returns up to limit symbols of daily rules whose candles were
// not refreshed since the given moment.
func (r *Repository) StaleSymbols(ctx context.Context, since time.Time, limit int) ([]string, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT DISTINCT s.symbol
		FROM rules r CROSS JOIN LATERAL unnest(r.symbols) AS s(symbol)
		LEFT JOIN daily_fetches f ON f.symbol = s.symbol
		WHERE NOT r.stream AND (f.fetched_at IS NULL OR f.fetched_at < $1)
		ORDER BY s.symbol LIMIT $2`, since, limit)
	if err != nil {
		return nil, fmt.Errorf("stale symbols: %w", err)
	}
	symbols, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("stale symbols: %w", err)
	}
	return symbols, nil
}

// FreshFundamentals returns the "endpoint symbol" pairs fetched since the
// given moment.
func (r *Repository) FreshFundamentals(ctx context.Context, since time.Time) (map[string]bool, error) {
	rows, err := r.pool.Query(ctx, `SELECT endpoint || ' ' || symbol FROM fundamentals WHERE fetched_at >= $1`, since)
	if err != nil {
		return nil, fmt.Errorf("fresh fundamentals: %w", err)
	}
	pairs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("fresh fundamentals: %w", err)
	}
	fresh := make(map[string]bool, len(pairs))
	for _, pair := range pairs {
		fresh[pair] = true
	}
	return fresh, nil
}

// Pending is a daily rule on a symbol that has a closed candle the rule was
// not evaluated on yet.
type Pending struct {
	RuleID    string
	UserID    string
	Condition []byte
	Symbol    string
	// Active is whether the condition held at the last evaluation; Seq is
	// the day number of the candle it was made on, -1 if there was none.
	Active bool
	Seq    int64
}

// Pending returns the rule and symbol pairs waiting for an evaluation,
// ordered by symbol.
func (r *Repository) Pending(ctx context.Context) ([]Pending, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT r.rule_id, r.user_id, r.condition, st.symbol, st.active, st.seq
		FROM rules r
		JOIN rule_state st USING (rule_id)
		JOIN daily_fetches f ON f.symbol = st.symbol
		WHERE NOT r.stream AND f.last_day IS NOT NULL AND st.seq < f.last_day - DATE '1970-01-01'
		ORDER BY st.symbol`)
	if err != nil {
		return nil, fmt.Errorf("pending daily rules: %w", err)
	}
	pending, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Pending, error) {
		var p Pending
		err := row.Scan(&p.RuleID, &p.UserID, &p.Condition, &p.Symbol, &p.Active, &p.Seq)
		return p, err
	})
	if err != nil {
		return nil, fmt.Errorf("pending daily rules: %w", err)
	}
	return pending, nil
}

// Advance records that a rule was evaluated on a symbol up to the candle
// with the given day number, whether or not its state changed.
func (r *Repository) Advance(ctx context.Context, ruleID, symbol string, seq int64) error {
	_, err := r.pool.Exec(ctx, `UPDATE rule_state SET seq = $3 WHERE rule_id = $1 AND symbol = $2 AND seq < $3`, ruleID, symbol, seq)
	if err != nil {
		return fmt.Errorf("advance daily rule: %w", err)
	}
	return nil
}

// NewsSymbols returns up to limit symbols of news rules whose news was not
// fetched since the given moment.
func (r *Repository) NewsSymbols(ctx context.Context, since time.Time, limit int) ([]string, error) {
	rows, err := r.pool.Query(ctx, `
		SELECT DISTINCT s.symbol
		FROM rules r CROSS JOIN LATERAL unnest(r.symbols) AS s(symbol)
		LEFT JOIN news_fetches f ON f.symbol = s.symbol
		WHERE NOT r.stream AND r.condition ? 'news' AND (f.fetched_at IS NULL OR f.fetched_at < $1)
		ORDER BY s.symbol LIMIT $2`, since, limit)
	if err != nil {
		return nil, fmt.Errorf("news symbols: %w", err)
	}
	symbols, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("news symbols: %w", err)
	}
	return symbols, nil
}

// SaveNews records the items fetched for a symbol. An item not seen before
// is marked as first seen now, except on the symbol's first fetch, where
// everything already published keeps its publication time.
func (r *Repository) SaveNews(ctx context.Context, symbol string, items []market.News, now time.Time) error {
	ids := make([]string, len(items))
	published := make([]time.Time, len(items))
	titles := make([]string, len(items))
	for i, item := range items {
		ids[i], published[i], titles[i] = item.ID, item.Published, item.Title
	}
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		_, err := tx.Exec(ctx, `
			INSERT INTO news_items (symbol, news_id, published_at, title, first_seen_at)
			SELECT $1, i, p, t,
				CASE WHEN EXISTS (SELECT 1 FROM news_fetches WHERE symbol = $1) THEN $5::timestamptz ELSE p END
			FROM unnest($2::text[], $3::timestamptz[], $4::text[]) AS x(i, p, t)
			ON CONFLICT DO NOTHING`, symbol, ids, published, titles, now)
		if err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `
			INSERT INTO news_fetches (symbol, fetched_at) VALUES ($1, $2)
			ON CONFLICT (symbol) DO UPDATE SET fetched_at = EXCLUDED.fetched_at`, symbol, now)
		return err
	})
	if err != nil {
		return fmt.Errorf("save news: %w", err)
	}
	return nil
}

// The alert id and the firing number both derive from the news item, so an
// item gives a rule one alert however often this runs, and a run cut short
// by a crash is completed by the next one.
const fireNewsSQL = `
INSERT INTO alerts (alert_id, user_id, rule_id, symbol, gen, triggered_at, detected_at, "values")
SELECT 'a_' || left(encode(sha256(convert_to(r.rule_id || '|' || n.symbol || '|' || n.news_id, 'UTF8')), 'hex'), 20),
	r.user_id, r.rule_id, n.symbol, ('x' || left(md5(n.news_id), 15))::bit(60)::bigint,
	n.published_at, clock_timestamp(), jsonb_build_object('news_id', n.news_id, 'title', n.title)
FROM rules r
CROSS JOIN LATERAL unnest(r.symbols) AS s(symbol)
JOIN news_items n ON n.symbol = s.symbol
WHERE NOT r.stream AND r.condition ? 'news'
	AND n.first_seen_at > r.created_at AND n.first_seen_at > $1
ON CONFLICT DO NOTHING`

// FireNews creates the alerts owed by news rules for items first seen since
// the given moment, and returns how many it created.
func (r *Repository) FireNews(ctx context.Context, since time.Time) (int64, error) {
	tag, err := r.pool.Exec(ctx, fireNewsSQL, since)
	if err != nil {
		return 0, fmt.Errorf("fire news: %w", err)
	}
	return tag.RowsAffected(), nil
}
