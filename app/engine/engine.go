// Package engine holds the types shared by the engine's evaluation and its
// store.
package engine

import (
	"encoding/json"
	"time"
)

// LoadedRule is a stored rule with its state on each symbol, as read at
// startup.
type LoadedRule struct {
	RuleID    string
	UserID    string
	Condition json.RawMessage
	// Active maps a symbol to whether the condition held at the last
	// recorded evaluation.
	Active map[string]bool
}

// SymbolState is what the engine remembers about a symbol between ticks.
type SymbolState struct {
	LastTick time.Time
	Price    float64
	// Series is the state of the symbol's indicators as JSON. In Effects,
	// nil means it did not change and the stored value stays.
	Series json.RawMessage
}

// Candle is a closed candle reduced to what indicators read.
type Candle struct {
	Start time.Time
	Close float64
}

// WarmRequest asks for the recent closed candles of a symbol at an interval,
// to bring a new indicator up to date with the market.
type WarmRequest struct {
	Symbol   string
	Interval string
}

// Transition is a rule's condition changing on a symbol. Active true is a
// firing and becomes an alert; false re-arms the rule.
type Transition struct {
	RuleID string
	UserID string
	Symbol string
	Active bool
	// Seq orders this change against every other change on the symbol.
	Seq         int64
	TriggeredAt time.Time
	Values      map[string]float64
}

// BatchResult is the outcome of an eval ticks request. Error is empty when
// every tick was applied.
type BatchResult struct {
	BatchID  string
	Accepted int
	Error    string
}

// Effects is everything one batch of records changed. It is committed as one
// transaction together with the offsets of those records.
type Effects struct {
	Transitions []Transition
	Results     []BatchResult
	Symbols     map[string]SymbolState
}

// NewEffects returns an empty set of effects.
func NewEffects() *Effects {
	return &Effects{Symbols: make(map[string]SymbolState)}
}
