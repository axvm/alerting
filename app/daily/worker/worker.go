// Package worker keeps daily data fresh and evaluates daily rules on it.
package worker

import (
	"context"
	"log/slog"
	"sort"
	"sync"
	"time"

	"alertengine/app/daily/repository"
	"alertengine/app/daily/service"
	"alertengine/app/engine"
	"alertengine/app/market"
	"alertengine/app/rule/condition"
)

const (
	cycleEvery = 30 * time.Second
	// fetchers bounds concurrent market calls.
	fetchers = 8
	// symbolsPerCycle bounds how many symbols one cycle refreshes, so that
	// rules are evaluated on what is already there while the rest loads.
	symbolsPerCycle = 500
	// fundamentalsPerCycle bounds one cycle's fundamentals calls likewise.
	fundamentalsPerCycle = 50
	// newsEvery is how often a symbol's news is fetched: one credit each.
	newsEvery = time.Minute
	// newsWindow is how far back an unfired news item is still fired. It
	// only has to cover the worker being down.
	newsWindow = 48 * time.Hour
)

// Store is what the worker reads and writes in the database.
type Store interface {
	DailyRules(ctx context.Context) ([]repository.Rule, error)
	StaleSymbols(ctx context.Context, since time.Time, limit int) ([]string, error)
	FreshFundamentals(ctx context.Context, since time.Time) (map[string]bool, error)
	Pending(ctx context.Context) ([]repository.Pending, error)
	Advance(ctx context.Context, ruleID, symbol string, seq int64) error
	NewsSymbols(ctx context.Context, since time.Time, limit int) ([]string, error)
	SaveNews(ctx context.Context, symbol string, items []market.News, now time.Time) error
	FireNews(ctx context.Context, since time.Time) (int64, error)
}

// NewsSource fetches a symbol's recent news.
type NewsSource interface {
	PressReleases(ctx context.Context, symbol string, priority market.Priority) ([]market.News, error)
}

// Data serves daily candles and fundamentals, fetching what is stale.
type Data interface {
	Candles(ctx context.Context, symbol string, priority market.Priority) ([]market.Candle, error)
	Fundamentals(ctx context.Context, symbol, endpoint string, priority market.Priority) (any, error)
	FieldValues(ctx context.Context, cond *condition.Condition, symbol string, priority market.Priority) (service.Values, error)
}

// Committer records rule firings exactly once; it is the engine's store.
type Committer interface {
	Commit(ctx context.Context, topic string, fx *engine.Effects, next map[int32]int64) error
}

// Worker refreshes the candles and fundamentals daily rules read, once a
// day per symbol, and evaluates each rule on every new closed candle.
type Worker struct {
	store     Store
	data      Data
	news      NewsSource
	committer Committer
	log       *slog.Logger
	now       func() time.Time
	every     time.Duration
	// How much one cycle refreshes at most.
	symbols      int
	fundamentals int
}

// New returns a daily worker.
func New(store Store, data Data, news NewsSource, committer Committer, log *slog.Logger) *Worker {
	return &Worker{
		store: store, data: data, news: news, committer: committer, log: log, now: time.Now, every: cycleEvery,
		symbols: symbolsPerCycle, fundamentals: fundamentalsPerCycle,
	}
}

// Run cycles until ctx is cancelled.
func (w *Worker) Run(ctx context.Context) error {
	for {
		if err := w.Cycle(ctx); err != nil && ctx.Err() == nil {
			w.log.Error("daily cycle failed", "error", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(w.every):
		}
	}
}

// Cycle fires news rules, refreshes stale data, then evaluates the rules
// that have a candle they have not seen.
func (w *Worker) Cycle(ctx context.Context) error {
	if err := w.fireNews(ctx); err != nil {
		return err
	}
	today := w.now().UTC().Truncate(24 * time.Hour)
	if err := w.refreshCandles(ctx, today); err != nil {
		return err
	}
	if err := w.refreshFundamentals(ctx, today); err != nil {
		return err
	}
	return w.evaluate(ctx)
}

// fireNews fetches the news of every symbol a news rule follows and fires
// each rule once per item that is new since the rule was created.
func (w *Worker) fireNews(ctx context.Context) error {
	now := w.now()
	symbols, err := w.store.NewsSymbols(ctx, now.Add(-newsEvery), w.symbols)
	if err != nil {
		return err
	}
	w.each(ctx, len(symbols), func(i int) {
		items, err := w.news.PressReleases(ctx, symbols[i], market.Background)
		if err == nil {
			err = w.store.SaveNews(ctx, symbols[i], items, w.now())
		}
		if err != nil && ctx.Err() == nil {
			w.log.Warn("news not refreshed", "symbol", symbols[i], "error", err)
		}
	})
	fired, err := w.store.FireNews(ctx, now.Add(-newsWindow))
	if err != nil {
		return err
	}
	if fired > 0 {
		w.log.Info("news alerts created", "count", fired)
	}
	return nil
}

func (w *Worker) refreshCandles(ctx context.Context, today time.Time) error {
	symbols, err := w.store.StaleSymbols(ctx, today, w.symbols)
	if err != nil {
		return err
	}
	w.each(ctx, len(symbols), func(i int) {
		if _, err := w.data.Candles(ctx, symbols[i], market.Background); err != nil && ctx.Err() == nil {
			w.log.Warn("daily candles not refreshed", "symbol", symbols[i], "error", err)
		}
	})
	return nil
}

// refreshFundamentals fetches what daily rules read and is not fresh, the
// cheapest endpoints first so that most rules are served soonest.
func (w *Worker) refreshFundamentals(ctx context.Context, today time.Time) error {
	rules, err := w.store.DailyRules(ctx)
	if err != nil {
		return err
	}
	fresh, err := w.store.FreshFundamentals(ctx, today)
	if err != nil {
		return err
	}

	type call struct{ endpoint, symbol string }
	var calls []call
	for _, rl := range rules {
		cond, err := condition.Parse(rl.Condition)
		if err != nil {
			continue
		}
		for _, operand := range cond.Operands() {
			field, ok := operand.(condition.Field)
			if !ok {
				continue
			}
			for _, symbol := range rl.Symbols {
				if key := field.Endpoint + " " + symbol; !fresh[key] {
					fresh[key] = true
					calls = append(calls, call{field.Endpoint, symbol})
				}
			}
		}
	}
	sort.SliceStable(calls, func(i, j int) bool {
		return market.FundamentalCost(calls[i].endpoint) < market.FundamentalCost(calls[j].endpoint)
	})
	if len(calls) > w.fundamentals {
		calls = calls[:w.fundamentals]
	}
	w.each(ctx, len(calls), func(i int) {
		if _, err := w.data.Fundamentals(ctx, calls[i].symbol, calls[i].endpoint, market.Background); err != nil && ctx.Err() == nil {
			w.log.Warn("fundamentals not refreshed", "symbol", calls[i].symbol, "endpoint", calls[i].endpoint, "error", err)
		}
	})
	return nil
}

// evaluate runs every pending rule over its symbol's candles and records
// the firings. Recording is idempotent, so a cycle cut short by a crash is
// simply done again.
func (w *Worker) evaluate(ctx context.Context) error {
	pending, err := w.store.Pending(ctx)
	if err != nil {
		return err
	}
	var candles []market.Candle
	symbol := ""
	for _, p := range pending {
		if ctx.Err() != nil {
			return nil
		}
		if p.Symbol != symbol {
			// Fresh by now, so this reads the cache.
			if candles, err = w.data.Candles(ctx, p.Symbol, market.Background); err != nil {
				w.log.Warn("daily rule not evaluated: no candles", "symbol", p.Symbol, "error", err)
				candles = nil
			}
			symbol = p.Symbol
		}
		if len(candles) == 0 {
			continue
		}
		if err := w.evaluateOne(ctx, p, candles); err != nil {
			w.log.Warn("daily rule not evaluated", "rule_id", p.RuleID, "symbol", p.Symbol, "error", err)
		}
	}
	return nil
}

func (w *Worker) evaluateOne(ctx context.Context, p repository.Pending, candles []market.Candle) error {
	cond, err := condition.Parse(p.Condition)
	if err != nil {
		return err
	}
	fields, err := w.data.FieldValues(ctx, cond, p.Symbol, market.Background)
	if err != nil {
		return err
	}
	days, err := service.BuildDays(cond, candles, fields)
	if err != nil {
		return err
	}

	steps, upTo := service.Evaluate(cond, days, p.Active, p.Seq)
	if len(steps) > 0 {
		fx := engine.NewEffects()
		for _, step := range steps {
			fx.Transitions = append(fx.Transitions, engine.Transition{
				RuleID: p.RuleID, UserID: p.UserID, Symbol: p.Symbol,
				Active: step.Active, Seq: step.Seq, TriggeredAt: step.Day, Values: step.Values,
			})
		}
		if err := w.committer.Commit(ctx, "", fx, nil); err != nil {
			return err
		}
	}
	return w.store.Advance(ctx, p.RuleID, p.Symbol, upTo)
}

// each runs do(0..n-1) on a bounded number of goroutines and waits.
func (w *Worker) each(ctx context.Context, n int, do func(i int)) {
	var wg sync.WaitGroup
	slots := make(chan struct{}, fetchers)
	for i := range n {
		select {
		case slots <- struct{}{}:
		case <-ctx.Done():
			wg.Wait()
			return
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-slots }()
			do(i)
		}()
	}
	wg.Wait()
}
