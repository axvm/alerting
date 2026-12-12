package repository

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"alertengine/app/engine"
)

// Store loads the engine's state at startup and commits each batch of
// effects.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore returns a store backed by pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// LoadRules returns every stream rule with its state on each symbol this
// engine owns. Daily rules belong to the daily worker.
func (s *Store) LoadRules(ctx context.Context, owns func(symbol string) bool) ([]engine.LoadedRule, error) {
	rows, err := s.pool.Query(ctx, `
		SELECT r.rule_id, r.user_id, r.condition, st.symbol, st.active
		FROM rules r JOIN rule_state st USING (rule_id)
		WHERE r.stream
		ORDER BY r.rule_id`)
	if err != nil {
		return nil, fmt.Errorf("engine store: load rules: %w", err)
	}
	defer rows.Close()

	var rules []engine.LoadedRule
	for rows.Next() {
		var ruleID, userID, symbol string
		var condition []byte
		var active bool
		if err := rows.Scan(&ruleID, &userID, &condition, &symbol, &active); err != nil {
			return nil, fmt.Errorf("engine store: load rules: %w", err)
		}
		if !owns(symbol) {
			continue
		}
		if n := len(rules); n == 0 || rules[n-1].RuleID != ruleID {
			rules = append(rules, engine.LoadedRule{RuleID: ruleID, UserID: userID, Condition: condition, Active: make(map[string]bool)})
		}
		rules[len(rules)-1].Active[symbol] = active
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("engine store: load rules: %w", err)
	}
	return rules, nil
}

// LoadSymbols returns the stored state of every symbol this engine owns.
func (s *Store) LoadSymbols(ctx context.Context, owns func(symbol string) bool) (map[string]engine.SymbolState, error) {
	rows, err := s.pool.Query(ctx, `SELECT symbol, last_ts, price, series FROM symbol_state`)
	if err != nil {
		return nil, fmt.Errorf("engine store: load symbols: %w", err)
	}
	defer rows.Close()

	symbols := make(map[string]engine.SymbolState)
	for rows.Next() {
		var symbol string
		var state engine.SymbolState
		var series []byte
		if err := rows.Scan(&symbol, &state.LastTick, &state.Price, &series); err != nil {
			return nil, fmt.Errorf("engine store: load symbols: %w", err)
		}
		if !owns(symbol) {
			continue
		}
		state.Series = series
		symbols[symbol] = state
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("engine store: load symbols: %w", err)
	}
	return symbols, nil
}

// A firing flips the state row and inserts the alert in one statement, and
// only if the row is still inactive and has not seen a newer change. Whoever
// attempts the same firing again, a replay or a second engine, updates no
// row and so inserts no alert.
const fireSQL = `
WITH fired AS (
	UPDATE rule_state SET active = true, gen = gen + 1, seq = $3
	WHERE rule_id = $1 AND symbol = $2 AND NOT active AND seq < $3
	RETURNING gen
)
INSERT INTO alerts (alert_id, user_id, rule_id, symbol, gen, triggered_at, detected_at, "values")
SELECT $4, $5, $1, $2, fired.gen, $6, clock_timestamp(), $7 FROM fired
ON CONFLICT DO NOTHING`

const rearmSQL = `
UPDATE rule_state SET active = false, seq = $3
WHERE rule_id = $1 AND symbol = $2 AND active AND seq < $3`

// A NULL series means the indicators did not change: the stored state stays.
const symbolSQL = `
INSERT INTO symbol_state (symbol, last_ts, price, series) VALUES ($1, $2, $3, $4)
ON CONFLICT (symbol) DO UPDATE SET last_ts = EXCLUDED.last_ts, price = EXCLUDED.price,
	series = COALESCE(EXCLUDED.series, symbol_state.series)`

const resultSQL = `
INSERT INTO eval_batches (batch_id, accepted, error) VALUES ($1, $2, NULLIF($3, ''))
ON CONFLICT DO NOTHING`

const offsetSQL = `
INSERT INTO stream_offsets (topic, partition, next_offset) VALUES ($1, $2, $3)
ON CONFLICT (topic, partition) DO UPDATE SET next_offset = EXCLUDED.next_offset
WHERE stream_offsets.next_offset < EXCLUDED.next_offset`

// Commit writes the effects of a batch of records and the offsets to resume
// from after them, in one transaction: after a crash the engine restarts
// either before the whole batch or after it.
func (s *Store) Commit(ctx context.Context, topic string, fx *engine.Effects, next map[int32]int64) error {
	batch := &pgx.Batch{}
	for _, tr := range fx.Transitions {
		if !tr.Active {
			batch.Queue(rearmSQL, tr.RuleID, tr.Symbol, tr.Seq)
			continue
		}
		values, err := json.Marshal(tr.Values)
		if err != nil {
			return fmt.Errorf("engine store: encode alert values: %w", err)
		}
		batch.Queue(fireSQL, tr.RuleID, tr.Symbol, tr.Seq, alertID(tr), tr.UserID, tr.TriggeredAt, values)
	}
	for symbol, state := range fx.Symbols {
		var series any
		if state.Series != nil {
			series = []byte(state.Series)
		}
		batch.Queue(symbolSQL, symbol, state.LastTick, state.Price, series)
	}
	for _, result := range fx.Results {
		batch.Queue(resultSQL, result.BatchID, result.Accepted, result.Error)
	}
	for partition, offset := range next {
		batch.Queue(offsetSQL, topic, partition, offset)
	}
	if batch.Len() == 0 {
		return nil
	}

	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return tx.SendBatch(ctx, batch).Close()
	})
	if err != nil {
		return fmt.Errorf("engine store: commit: %w", err)
	}
	return nil
}

// alertID is derived from what fired, so the same firing always has the same
// id.
func alertID(tr engine.Transition) string {
	sum := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%d", tr.RuleID, tr.Symbol, tr.Seq))
	return "a_" + hex.EncodeToString(sum[:10])
}
