package worker

import (
	"context"
	"io"
	"log/slog"
	"sort"
	"sync"
	"testing"
	"time"

	"alertengine/app/daily/repository"
	"alertengine/app/daily/service"
	"alertengine/app/engine"
	"alertengine/app/market"
	"alertengine/app/rule/condition"
)

const priceAbove10 = `{"left":{"price":{}},"op":"gt","right":{"value":10}}`

func day(d int, closePrice float64) market.Candle {
	return market.Candle{Start: time.Date(2026, 12, d, 0, 0, 0, 0, time.UTC), Close: closePrice}
}

// world is the database and the market as the worker sees them.
type world struct {
	mu sync.Mutex

	rules   []repository.Rule
	state   map[string]*repository.Pending // by rule and symbol
	candles map[string][]market.Candle     // what the market has
	fetched map[string]bool                // candles refreshed today
	fields  map[string]service.Values      // by symbol

	newsBySymbol map[string][]market.News // what the market has
	newsRules    []string                 // symbols news rules follow
	newsSeen     map[string]bool          // items saved, by symbol and id
	newsPolls    map[string]int
	newsFired    int

	candleFetches      map[string]int
	fundamentalFetches []string
	transitions        []engine.Transition
}

func newWorld() *world {
	return &world{
		state: map[string]*repository.Pending{}, candles: map[string][]market.Candle{}, fetched: map[string]bool{},
		fields: map[string]service.Values{}, candleFetches: map[string]int{},
		newsBySymbol: map[string][]market.News{}, newsSeen: map[string]bool{}, newsPolls: map[string]int{},
	}
}

func (w *world) addRule(id, cond string, symbols ...string) {
	w.rules = append(w.rules, repository.Rule{ID: id, Symbols: symbols, Condition: []byte(cond)})
	for _, symbol := range symbols {
		w.state[id+" "+symbol] = &repository.Pending{RuleID: id, UserID: "u1", Condition: []byte(cond), Symbol: symbol, Seq: -1}
	}
}

func (w *world) DailyRules(context.Context) ([]repository.Rule, error) { return w.rules, nil }

func (w *world) StaleSymbols(context.Context, time.Time, int) ([]string, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	seen := map[string]bool{}
	var stale []string
	for _, rl := range w.rules {
		for _, symbol := range rl.Symbols {
			if !w.fetched[symbol] && !seen[symbol] {
				seen[symbol] = true
				stale = append(stale, symbol)
			}
		}
	}
	return stale, nil
}

func (w *world) FreshFundamentals(context.Context, time.Time) (map[string]bool, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	fresh := map[string]bool{}
	for _, pair := range w.fundamentalFetches {
		fresh[pair] = true
	}
	return fresh, nil
}

func (w *world) Pending(context.Context) ([]repository.Pending, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	var pending []repository.Pending
	for _, rl := range w.rules {
		for _, symbol := range rl.Symbols {
			st := w.state[rl.ID+" "+symbol]
			if candles := w.candles[symbol]; w.fetched[symbol] && len(candles) > 0 && st.Seq < service.DayNumber(candles[len(candles)-1].Start) {
				pending = append(pending, *st)
			}
		}
	}
	return pending, nil
}

func (w *world) Advance(_ context.Context, ruleID, symbol string, seq int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if st := w.state[ruleID+" "+symbol]; st.Seq < seq {
		st.Seq = seq
	}
	return nil
}

func (w *world) Candles(_ context.Context, symbol string, priority market.Priority) ([]market.Candle, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if !w.fetched[symbol] {
		if priority != market.Background {
			panic("the worker must fetch at background priority")
		}
		w.fetched[symbol] = true
		w.candleFetches[symbol]++
	}
	return w.candles[symbol], nil
}

func (w *world) Fundamentals(_ context.Context, symbol, endpoint string, _ market.Priority) (any, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.fundamentalFetches = append(w.fundamentalFetches, endpoint+" "+symbol)
	return nil, nil
}

func (w *world) FieldValues(_ context.Context, _ *condition.Condition, symbol string, _ market.Priority) (service.Values, error) {
	return w.fields[symbol], nil
}

// Commit applies transitions as the engine's store does: only a real change
// of state newer than the recorded one counts.
func (w *world) Commit(_ context.Context, _ string, fx *engine.Effects, _ map[int32]int64) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, tr := range fx.Transitions {
		st := w.state[tr.RuleID+" "+tr.Symbol]
		if st.Active == tr.Active || st.Seq >= tr.Seq {
			continue
		}
		st.Active, st.Seq = tr.Active, tr.Seq
		w.transitions = append(w.transitions, tr)
	}
	return nil
}

func (w *world) firings() []engine.Transition {
	var fired []engine.Transition
	for _, tr := range w.transitions {
		if tr.Active {
			fired = append(fired, tr)
		}
	}
	return fired
}

func (w *world) NewsSymbols(context.Context, time.Time, int) ([]string, error) {
	return w.newsRules, nil
}

func (w *world) PressReleases(_ context.Context, symbol string, priority market.Priority) ([]market.News, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if priority != market.Background {
		panic("the worker must fetch at background priority")
	}
	w.newsPolls[symbol]++
	return w.newsBySymbol[symbol], nil
}

func (w *world) SaveNews(_ context.Context, symbol string, items []market.News, _ time.Time) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	for _, item := range items {
		w.newsSeen[symbol+" "+item.ID] = true
	}
	return nil
}

func (w *world) FireNews(context.Context, time.Time) (int64, error) {
	w.newsFired++
	return 0, nil
}

func newWorker(w *world) *Worker {
	return New(w, w, w, w, slog.New(slog.NewTextHandler(io.Discard, nil)))
}

func TestCycleFetchesEachSymbolOnceAndFiresOnce(t *testing.T) {
	w := newWorld()
	w.candles["AAPL"] = []market.Candle{day(9, 9), day(10, 9), day(11, 12)}
	// Two rules of two users on one symbol: one fetch serves both.
	w.addRule("r1", priceAbove10, "AAPL")
	w.addRule("r2", priceAbove10, "AAPL")
	worker := newWorker(w)
	ctx := context.Background()

	for range 3 {
		if err := worker.Cycle(ctx); err != nil {
			t.Fatal(err)
		}
	}
	if w.candleFetches["AAPL"] != 1 {
		t.Fatalf("%d fetches of AAPL over three cycles with two rules, want 1", w.candleFetches["AAPL"])
	}
	fired := w.firings()
	if len(fired) != 2 {
		t.Fatalf("%d firings, want one per rule and no repeats", len(fired))
	}
	if !fired[0].TriggeredAt.Equal(day(11, 0).Start) || fired[0].Values["price"] != 12 || fired[0].UserID != "u1" {
		t.Fatalf("firing = %+v, want the newest candle's date and price", fired[0])
	}
}

func TestNewCandleIsEvaluatedTheNextDay(t *testing.T) {
	w := newWorld()
	w.candles["AAPL"] = []market.Candle{day(9, 9), day(10, 12)}
	w.addRule("r1", priceAbove10, "AAPL")
	worker := newWorker(w)
	ctx := context.Background()
	if err := worker.Cycle(ctx); err != nil {
		t.Fatal(err)
	}

	// The next day: two more candles, falling below and rising again.
	w.candles["AAPL"] = append(w.candles["AAPL"], day(11, 8), day(12, 15))
	w.fetched["AAPL"] = false
	if err := worker.Cycle(ctx); err != nil {
		t.Fatal(err)
	}
	if err := worker.Cycle(ctx); err != nil {
		t.Fatal(err)
	}

	fired := w.firings()
	if len(fired) != 2 || !fired[0].TriggeredAt.Equal(day(10, 0).Start) || !fired[1].TriggeredAt.Equal(day(12, 0).Start) {
		t.Fatalf("firings = %+v, want 12-10 and, after the re-arm on 12-11, 12-12", fired)
	}
}

func TestRuleThatDoesNotFireStillMovesOn(t *testing.T) {
	w := newWorld()
	w.candles["AAPL"] = []market.Candle{day(9, 9), day(10, 9)}
	w.addRule("r1", priceAbove10, "AAPL")
	worker := newWorker(w)
	if err := worker.Cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if pending, _ := w.Pending(context.Background()); len(pending) != 0 {
		t.Fatal("a rule that did not fire stays pending and would be recomputed every cycle")
	}
	if len(w.transitions) != 0 {
		t.Fatalf("transitions = %+v", w.transitions)
	}
}

func TestFundamentalsAreFetchedOncePerSymbolAndEndpointCheapestFirst(t *testing.T) {
	w := newWorld()
	w.candles["AAPL"] = []market.Candle{day(10, 9), day(11, 12)}
	w.candles["MSFT"] = []market.Candle{day(10, 9), day(11, 12)}
	w.fields["MSFT"] = service.Values{"earnings.earnings.0.surprise_prc": 3}
	gated := `{"all":[{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"lt","right":{"value":5}},
		{"left":{"price":{}},"op":"gt","right":{"value":10}}]}`
	pe := `{"left":{"field":"statistics.statistics.valuations_metrics.trailing_pe"},"op":"lt","right":{"value":20}}`
	w.addRule("r1", pe, "AAPL")
	w.addRule("r2", gated, "AAPL", "MSFT")
	w.addRule("r3", gated, "MSFT")
	worker := newWorker(w)
	// Room for two calls a cycle: the two 20-credit earnings calls go
	// before the 50-credit statistics call, which waits for the next cycle.
	worker.fundamentals = 2

	if err := worker.Cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	first := append([]string(nil), w.fundamentalFetches...)
	sort.Strings(first)
	if len(first) != 2 || first[0] != "earnings AAPL" || first[1] != "earnings MSFT" {
		t.Fatalf("first cycle fetched %v, want the two earnings calls", first)
	}
	for range 2 {
		if err := worker.Cycle(context.Background()); err != nil {
			t.Fatal(err)
		}
	}
	if len(w.fundamentalFetches) != 3 || w.fundamentalFetches[2] != "statistics AAPL" {
		t.Fatalf("fetches = %v, want statistics once, after the earnings calls, and nothing twice", w.fundamentalFetches)
	}
	// Only MSFT has a surprise below 5; AAPL has no value, so it is false.
	fired := w.firings()
	if len(fired) != 2 || fired[0].Symbol != "MSFT" || fired[1].Symbol != "MSFT" {
		t.Fatalf("firings = %+v, want r2 and r3 on MSFT only", fired)
	}
}

func TestNewsIsFetchedSavedAndThenFired(t *testing.T) {
	w := newWorld()
	w.newsRules = []string{"AAPL", "SPY"}
	w.newsBySymbol["AAPL"] = []market.News{{ID: "n1", Title: "first"}, {ID: "n2", Title: "second"}}
	worker := newWorker(w)

	if err := worker.Cycle(context.Background()); err != nil {
		t.Fatal(err)
	}
	if w.newsPolls["AAPL"] != 1 || w.newsPolls["SPY"] != 1 {
		t.Fatalf("polls = %v, want one call per symbol", w.newsPolls)
	}
	if !w.newsSeen["AAPL n1"] || !w.newsSeen["AAPL n2"] || len(w.newsSeen) != 2 {
		t.Fatalf("saved = %v, want both AAPL items and nothing for SPY", w.newsSeen)
	}
	if w.newsFired != 1 {
		t.Fatalf("news rules were fired %d times in one cycle, want once, after the items were saved", w.newsFired)
	}
}
