// Package service is the engine's evaluation: it applies ticks and rule
// changes to in-memory state and reports what changed.
package service

import (
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"strings"
	"time"

	"alertengine/app/engine"
	"alertengine/app/event"
	"alertengine/app/indicator"
	"alertengine/app/rule/condition"
)

// streamIntervals are the candle intervals built from ticks.
var streamIntervals = map[string]time.Duration{
	"1min": time.Minute,
	"5min": 5 * time.Minute,
	"1h":   time.Hour,
}

// maxPendingCloses bounds what a series buffers while its history loads.
const maxPendingCloses = 2000

// maxWarmAttempts bounds how often history is fetched again because it does
// not reach the candle that has just closed. The market publishes a closed
// candle some tens of seconds late; a market that is shut never does.
const maxWarmAttempts = 4

// nothingCovered is series.covered when no history was fed.
const nothingCovered = math.MinInt64

// Evaluator owns the state of every symbol. It is not safe for concurrent
// use: one goroutine feeds it records in partition order.
type Evaluator struct {
	symbols map[string]*symbolState
	rules   map[string]*ruleEntry
	dirty   map[string]*symbolState
	log     *slog.Logger

	// warm says whether a new indicator on a market symbol waits for its
	// recent history. Without it, and always for EVAL: symbols, an indicator
	// starts from the candles the engine builds itself.
	warm         bool
	now          func() time.Time
	warmRequests []engine.WarmRequest
}

// ruleEntry is a compiled rule, shared by all the symbols it is attached to.
type ruleEntry struct {
	id, userID string
	condition  *condition.Condition
	symbols    int
}

// attachment is a rule on one symbol. active is whether its condition held
// at the last tick; the rule fires when it turns true.
type attachment struct {
	rule   *ruleEntry
	active bool
}

type symbolState struct {
	hasTick  bool
	lastTick time.Time
	price    float64
	// The price before the latest tick, for crossing operators.
	hasPrev   bool
	prevPrice float64

	rules  []*attachment
	series map[string]*series
	// order is series in a fixed order, so a tick walks a slice.
	order []*series
	// stored is series state read at startup and not yet claimed by a rule.
	stored map[string]storedSeries
}

// series is one indicator on one symbol, shared by every rule that reads it.
// It is fed the close of each candle as the candle ends, which is when the
// first tick of a later interval arrives.
type series struct {
	key          string
	intervalName string
	interval     time.Duration
	calc         indicator.Calculator
	refs         int

	// The value at the latest tick and at the one before it.
	cur, prev     float64
	curOK, prevOK bool

	// While warming the series has no value: the candles the engine closes
	// are buffered until the market history arrives and is fed in ahead of
	// them.
	warming  bool
	pending  []ownClose
	attempts int
	// covered is the last candle the market history supplied. The engine's
	// own close of that candle or an older one is not fed again.
	covered int64
}

// ownClose is a candle the engine closed itself.
type ownClose struct {
	bucket int64
	price  float64
}

type storedSeries struct {
	Calc    json.RawMessage `json:"calc"`
	Cur     float64         `json:"cur"`
	CurOK   bool            `json:"cur_ok"`
	Covered int64           `json:"covered"`
}

// view reads a symbol's operand values at the latest tick or at the one
// before it.
type view struct {
	st   *symbolState
	prev bool
}

func (v view) Lookup(key string) (float64, bool) {
	if key == condition.PriceKey {
		if v.prev {
			return v.st.prevPrice, v.st.hasPrev
		}
		return v.st.price, v.st.hasTick
	}
	s := v.st.series[key]
	if s == nil {
		return 0, false
	}
	if v.prev {
		return s.prev, s.prevOK
	}
	return s.cur, s.curOK
}

// Options configures an Evaluator.
type Options struct {
	// Warm makes a new indicator on a market symbol wait for its recent
	// history, requested through TakeWarmRequests.
	Warm bool
	// Now is the clock; nil means time.Now.
	Now func() time.Time
}

// New returns an evaluator restored from stored rules and symbol state.
func New(rules []engine.LoadedRule, symbols map[string]engine.SymbolState, log *slog.Logger, opts Options) *Evaluator {
	e := &Evaluator{
		symbols: make(map[string]*symbolState, len(symbols)),
		rules:   make(map[string]*ruleEntry, len(rules)),
		dirty:   make(map[string]*symbolState),
		log:     log,
		warm:    opts.Warm,
		now:     opts.Now,
	}
	if e.now == nil {
		e.now = time.Now
	}
	for symbol, state := range symbols {
		st := e.symbol(symbol)
		st.hasTick, st.lastTick, st.price = true, state.LastTick, state.Price
		if len(state.Series) > 0 {
			if err := json.Unmarshal(state.Series, &st.stored); err != nil {
				log.Error("ignored unreadable indicator state", "symbol", symbol, "error", err)
			}
		}
	}
	for _, rl := range rules {
		for symbol, active := range rl.Active {
			e.attach(event.Rule{RuleID: rl.RuleID, UserID: rl.UserID, Symbol: symbol, Condition: rl.Condition}, active)
		}
	}
	for _, st := range e.symbols {
		st.stored = nil
	}
	return e
}

// Handle applies one message. offset is the record's offset in its
// partition; together with a tick's position in the message it orders every
// change on a symbol. Changes are appended to fx.
func (e *Evaluator) Handle(msg event.Envelope, offset int64, fx *engine.Effects) {
	switch msg.Type {
	case event.TypeRuleAdded:
		e.attach(*msg.Rule, false)
	case event.TypeRuleRemoved:
		e.detach(msg.Rule.RuleID, msg.Rule.Symbol)
	case event.TypeTicks:
		e.handleTicks(msg, offset, fx)
	}
}

func (e *Evaluator) handleTicks(msg event.Envelope, offset int64, fx *engine.Effects) {
	base := offset * event.MaxTicksPerMessage

	if msg.BatchID == "" {
		// Live ticks: one that arrives out of order is dropped, the rest
		// stand.
		for i, tick := range msg.Ticks {
			if st := e.symbols[tick.Symbol]; st != nil && st.hasTick && tick.Timestamp.Before(st.lastTick) {
				e.log.Debug("dropped an out-of-order tick", "symbol", tick.Symbol, "timestamp", tick.Timestamp, "previous", st.lastTick)
				continue
			}
			e.apply(tick, base+int64(i), fx)
		}
		return
	}

	// An eval request is all or nothing, so check every tick before applying
	// any.
	if reason := e.checkOrder(msg.Ticks); reason != "" {
		fx.Results = append(fx.Results, engine.BatchResult{BatchID: msg.BatchID, Error: reason})
		return
	}
	for i, tick := range msg.Ticks {
		e.apply(tick, base+int64(i), fx)
	}
	fx.Results = append(fx.Results, engine.BatchResult{BatchID: msg.BatchID, Accepted: len(msg.Ticks)})
}

// checkOrder returns why the batch cannot be applied, or "" if it can: each
// symbol's ticks must not go back in time, against the stored state and
// within the batch.
func (e *Evaluator) checkOrder(ticks []event.Tick) string {
	last := make(map[string]time.Time)
	for i, tick := range ticks {
		previous, seen := last[tick.Symbol]
		if !seen {
			if st := e.symbols[tick.Symbol]; st != nil && st.hasTick {
				previous, seen = st.lastTick, true
			}
		}
		if seen && tick.Timestamp.Before(previous) {
			return fmt.Sprintf("ticks[%d]: %s timestamp %s is before the previous tick at %s",
				i, tick.Symbol, event.FormatTime(tick.Timestamp), event.FormatTime(previous))
		}
		last[tick.Symbol] = tick.Timestamp
	}
	return ""
}

func (e *Evaluator) apply(tick event.Tick, seq int64, fx *engine.Effects) {
	st := e.symbol(tick.Symbol)

	// A candle ends when a tick arrives in a later interval; its close is
	// the price of the tick before, which is still in st.price here.
	for _, s := range st.order {
		s.prev, s.prevOK = s.cur, s.curOK
		if !st.hasTick {
			continue
		}
		closed := bucket(st.lastTick, s.interval)
		if bucket(tick.Timestamp, s.interval) <= closed {
			continue
		}
		switch {
		case s.warming:
			if len(s.pending) < maxPendingCloses {
				s.pending = append(s.pending, ownClose{bucket: closed, price: st.price})
			}
		case closed > s.covered:
			s.calc.Update(st.price)
			s.cur, s.curOK = s.calc.Value()
			e.dirty[tick.Symbol] = st
		}
	}

	st.prevPrice, st.hasPrev = st.price, st.hasTick
	st.hasTick, st.lastTick, st.price = true, tick.Timestamp, tick.Price
	fx.Symbols[tick.Symbol] = engine.SymbolState{LastTick: tick.Timestamp, Price: tick.Price}

	prev, cur := view{st: st, prev: true}, view{st: st}
	for _, a := range st.rules {
		now := a.rule.condition.Eval(prev, cur)
		if now == a.active {
			continue
		}
		a.active = now
		transition := engine.Transition{
			RuleID: a.rule.id, UserID: a.rule.userID, Symbol: tick.Symbol,
			Active: now, Seq: seq, TriggeredAt: tick.Timestamp,
		}
		if now {
			transition.Values = a.rule.condition.Values(cur)
		}
		fx.Transitions = append(fx.Transitions, transition)
	}
}

// Finish adds to fx the indicator state of every symbol whose indicators
// changed since the last call. Call it once per batch, before committing.
func (e *Evaluator) Finish(fx *engine.Effects) {
	for name, st := range e.dirty {
		if !st.hasTick {
			// Nothing to anchor the state to yet; it stays dirty and is
			// saved with the symbol's first tick.
			continue
		}
		stored := make(map[string]storedSeries, len(st.order))
		for _, s := range st.order {
			if s.warming {
				continue
			}
			calc, err := json.Marshal(s.calc)
			if err != nil {
				e.log.Error("could not encode indicator state", "symbol", name, "series", s.key, "error", err)
				continue
			}
			stored[s.key] = storedSeries{Calc: calc, Cur: s.cur, CurOK: s.curOK, Covered: s.covered}
		}
		encoded, err := json.Marshal(stored)
		if err != nil {
			e.log.Error("could not encode indicator state", "symbol", name, "error", err)
			continue
		}
		fx.Symbols[name] = engine.SymbolState{LastTick: st.lastTick, Price: st.price, Series: encoded}
		delete(e.dirty, name)
	}
}

// TakeWarmRequests returns the history requests raised since the last call.
func (e *Evaluator) TakeWarmRequests() []engine.WarmRequest {
	requests := e.warmRequests
	e.warmRequests = nil
	return requests
}

// ApplyWarmup feeds a symbol's market history, oldest first, into every
// series that is waiting for it at that interval, followed by the later
// candles the engine closed itself. After it the series has a value.
//
// It reports true when the history should be fetched again instead: it does
// not yet contain the candle that has just closed, and joining it to the
// engine's own candles now would leave that candle out.
func (e *Evaluator) ApplyWarmup(req engine.WarmRequest, candles []engine.Candle) (again bool) {
	st := e.symbols[req.Symbol]
	if st == nil {
		return false
	}
	for _, s := range st.order {
		if !s.warming || s.intervalName != req.Interval {
			continue
		}
		// The candle open now is the engine's to close, whatever the
		// history says about it.
		open := bucket(e.now(), s.interval)
		last := int64(nothingCovered)
		for _, candle := range candles {
			if b := bucket(candle.Start, s.interval); b < open {
				last = max(last, b)
			}
		}
		if s.attempts++; last < open-1 && s.attempts < maxWarmAttempts {
			again = true
			continue
		}

		calc, err := newCalculator(s.key)
		if err != nil {
			continue
		}
		for _, candle := range candles {
			if bucket(candle.Start, s.interval) <= last {
				calc.Update(candle.Close)
			}
		}
		for _, own := range s.pending {
			if own.bucket > last {
				calc.Update(own.price)
			}
		}
		s.calc, s.pending, s.warming, s.covered = calc, nil, false, last
		s.cur, s.curOK = calc.Value()
		e.dirty[req.Symbol] = st
	}
	return again
}

func bucket(t time.Time, interval time.Duration) int64 {
	return t.UnixNano() / int64(interval)
}

func (e *Evaluator) symbol(name string) *symbolState {
	st := e.symbols[name]
	if st == nil {
		st = &symbolState{}
		e.symbols[name] = st
	}
	return st
}

// attach adds a rule to a symbol. Attaching one that is already there keeps
// its state, so a replayed message changes nothing.
func (e *Evaluator) attach(rl event.Rule, active bool) {
	st := e.symbol(rl.Symbol)
	for _, a := range st.rules {
		if a.rule.id == rl.RuleID {
			return
		}
	}

	entry := e.rules[rl.RuleID]
	if entry == nil {
		cond, err := condition.Parse(rl.Condition)
		if err != nil {
			e.log.Error("skipped a rule whose condition does not parse", "rule_id", rl.RuleID, "error", err)
			return
		}
		if cond.Daily() {
			return // evaluated on daily candles by the daily worker
		}
		entry = &ruleEntry{id: rl.RuleID, userID: rl.UserID, condition: cond}
		e.rules[rl.RuleID] = entry
	}
	entry.symbols++
	st.rules = append(st.rules, &attachment{rule: entry, active: active})
	for _, operand := range entry.condition.Operands() {
		if ind, ok := operand.(condition.Indicator); ok {
			e.track(rl.Symbol, st, ind)
		}
	}
}

// track makes sure the symbol computes the indicator and counts the rule as
// one of its readers.
func (e *Evaluator) track(symbol string, st *symbolState, ind condition.Indicator) {
	interval, ok := streamIntervals[ind.Interval]
	if !ok {
		return // a daily indicator: not computed from ticks
	}
	if s := st.series[ind.Key()]; s != nil {
		s.refs++
		return
	}
	calc, err := indicator.New(ind.Name, ind.Params)
	if err != nil {
		e.log.Error("skipped an indicator that does not build", "series", ind.Key(), "error", err)
		return
	}
	s := &series{key: ind.Key(), intervalName: ind.Interval, interval: interval, calc: calc, refs: 1, covered: nothingCovered}

	restored := false
	if saved, ok := st.stored[s.key]; ok {
		if err := json.Unmarshal(saved.Calc, s.calc); err == nil {
			s.cur, s.curOK = saved.Cur, saved.CurOK
			s.prev, s.prevOK = saved.Cur, saved.CurOK
			s.covered = saved.Covered
			restored = true
		}
	}
	// A market symbol takes its history from the market, unless the state
	// restored for it is recent enough to simply continue.
	current := restored && st.hasTick && e.now().Sub(st.lastTick) < 2*interval
	if e.warm && !strings.HasPrefix(symbol, event.EvalPrefix) && !current {
		s.cur, s.curOK, s.prev, s.prevOK = 0, false, 0, false
		e.requestWarmup(symbol, st, ind.Interval)
		s.warming = true
	}

	if st.series == nil {
		st.series = make(map[string]*series)
	}
	st.series[s.key] = s
	st.order = append(st.order, s)
}

func (e *Evaluator) requestWarmup(symbol string, st *symbolState, interval string) {
	for _, s := range st.order {
		if s.warming && s.intervalName == interval {
			return // already asked for this symbol and interval
		}
	}
	e.warmRequests = append(e.warmRequests, engine.WarmRequest{Symbol: symbol, Interval: interval})
}

func (e *Evaluator) untrack(st *symbolState, key string) {
	s := st.series[key]
	if s == nil {
		return
	}
	if s.refs--; s.refs > 0 {
		return
	}
	delete(st.series, key)
	for i, other := range st.order {
		if other == s {
			st.order = append(st.order[:i], st.order[i+1:]...)
			break
		}
	}
}

// newCalculator builds a fresh calculator for a series already tracked.
func newCalculator(key string) (indicator.Calculator, error) {
	parts := strings.Split(key, ":")
	params := make(map[string]string, len(parts))
	for _, part := range parts[2:] {
		name, value, _ := strings.Cut(part, "=")
		params[name] = value
	}
	return indicator.New(parts[0], params)
}

func (e *Evaluator) detach(ruleID, symbol string) {
	st := e.symbols[symbol]
	if st == nil {
		return
	}
	for i, a := range st.rules {
		if a.rule.id != ruleID {
			continue
		}
		st.rules = append(st.rules[:i], st.rules[i+1:]...)
		for _, operand := range a.rule.condition.Operands() {
			if ind, ok := operand.(condition.Indicator); ok {
				e.untrack(st, ind.Key())
			}
		}
		if a.rule.symbols--; a.rule.symbols == 0 {
			delete(e.rules, ruleID)
		}
		return
	}
}
