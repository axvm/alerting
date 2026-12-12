package service

import (
	"encoding/json"
	"io"
	"log/slog"
	"math"
	"testing"
	"time"

	"alertengine/app/engine"
	"alertengine/app/event"
)

const smaKey = "sma:1min:time_period=3"

func indicatorRule(id, symbol, left, op, right string) event.Envelope {
	cond := json.RawMessage(`{"left":` + left + `,"op":"` + op + `","right":` + right + `}`)
	return event.Envelope{Type: event.TypeRuleAdded, Rule: &event.Rule{RuleID: id, UserID: "u1", Symbol: symbol, Condition: cond}}
}

const (
	sma3   = `{"indicator":{"name":"sma","interval":"1min","time_period":3}}`
	price  = `{"price":{}}`
	value8 = `{"value":8}`
)

// at places a tick at minute:second after t0.
func at(symbol string, price float64, minute, second int) event.Tick {
	return event.Tick{Symbol: symbol, Price: price, Timestamp: t0.Add(time.Duration(minute)*time.Minute + time.Duration(second)*time.Second)}
}

func smaOf(e *Evaluator, symbol string) (float64, bool) {
	s := e.symbols[symbol].series[smaKey]
	return s.cur, s.curOK
}

func TestIndicatorChangesOnlyWhenACandleCloses(t *testing.T) {
	e := newEvaluator(nil, nil)
	run(e, indicatorRule("r1", "EVAL:A", sma3, "gt", value8))

	// Minute 0 closes at 10, minute 1 at 12, minute 2 at 20.
	run(e, evalBatch("b1",
		at("EVAL:A", 9, 0, 5), at("EVAL:A", 10, 0, 50),
		at("EVAL:A", 11, 1, 5), at("EVAL:A", 12, 1, 50),
		at("EVAL:A", 30, 2, 5), at("EVAL:A", 20, 2, 50),
	))
	if _, ok := smaOf(e, "EVAL:A"); ok {
		t.Fatal("SMA(3) has a value with only two closed candles: the third is still open")
	}

	// The first tick of minute 3 closes minute 2.
	run(e, evalBatch("b2", at("EVAL:A", 100, 3, 1)))
	if got, ok := smaOf(e, "EVAL:A"); !ok || got != 14 {
		t.Fatalf("after three closed candles SMA = %v (ok %v), want (10+12+20)/3 = 14", got, ok)
	}

	// More ticks inside minute 3 leave it alone.
	run(e, evalBatch("b3", at("EVAL:A", 500, 3, 30), at("EVAL:A", 1, 3, 59)))
	if got, _ := smaOf(e, "EVAL:A"); got != 14 {
		t.Fatalf("SMA moved to %v on ticks inside an open candle", got)
	}
}

func TestIndicatorRuleFiresOnTheTickThatClosesTheCandle(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		indicatorRule("r1", "EVAL:A", sma3, "gt", value8),
		evalBatch("b1", at("EVAL:A", 10, 0, 0), at("EVAL:A", 12, 1, 0), at("EVAL:A", 20, 2, 0), at("EVAL:A", 7, 3, 0), at("EVAL:A", 7, 3, 30)),
	)
	fired := firings(fx)
	if len(fired) != 1 {
		t.Fatalf("fired %d times, want 1", len(fired))
	}
	if want := t0.Add(3 * time.Minute); !fired[0].TriggeredAt.Equal(want) {
		t.Fatalf("triggered at %v, want %v: the first tick of the next minute", fired[0].TriggeredAt, want)
	}
	if fired[0].Values[smaKey] != 14 {
		t.Fatalf("values = %v, want the SMA that fired", fired[0].Values)
	}
}

func TestPriceCrossingAnIndicator(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		indicatorRule("r1", "EVAL:A", price, "crosses_above", sma3),
		evalBatch("b1",
			at("EVAL:A", 10, 0, 0), at("EVAL:A", 12, 1, 0), at("EVAL:A", 20, 2, 0),
			at("EVAL:A", 13, 3, 0),    // SMA appears: 14. Price 13 is below; no previous SMA, no crossing
			at("EVAL:A", 13.5, 3, 20), // still below
			at("EVAL:A", 14.5, 3, 40), // 13.5 <= 14 and 14.5 > 14: crossing
			at("EVAL:A", 15, 3, 50),   // already above
		),
	)
	fired := firings(fx)
	if len(fired) != 1 || !fired[0].TriggeredAt.Equal(t0.Add(3*time.Minute+40*time.Second)) {
		t.Fatalf("firings = %+v, want one at 3:40", fired)
	}
}

func TestMinuteWithoutTicksMakesNoCandle(t *testing.T) {
	e := newEvaluator(nil, nil)
	run(e, indicatorRule("r1", "EVAL:A", sma3, "gt", value8),
		// Minutes 0 and 1, then nothing until minute 7.
		evalBatch("b1", at("EVAL:A", 10, 0, 0), at("EVAL:A", 12, 1, 0), at("EVAL:A", 20, 7, 0), at("EVAL:A", 20, 8, 0)))
	// Closed: minute 0 (10), minute 1 (12), minute 7 (20). Empty minutes add nothing.
	if got, ok := smaOf(e, "EVAL:A"); !ok || got != 14 {
		t.Fatalf("SMA = %v (ok %v), want 14 from exactly three candles", got, ok)
	}
}

func TestRulesShareOneSeriesAndReleaseIt(t *testing.T) {
	e := newEvaluator(nil, nil)
	run(e,
		indicatorRule("r1", "EVAL:A", sma3, "gt", value8),
		indicatorRule("r2", "EVAL:A", price, "lt", sma3),
	)
	st := e.symbols["EVAL:A"]
	if len(st.order) != 1 || st.series[smaKey].refs != 2 {
		t.Fatalf("want one shared series with two readers, got %d series", len(st.order))
	}

	run(e, event.Envelope{Type: event.TypeRuleRemoved, Rule: &event.Rule{RuleID: "r1", Symbol: "EVAL:A"}})
	if len(st.order) != 1 {
		t.Fatal("series dropped while a rule still reads it")
	}
	run(e, event.Envelope{Type: event.TypeRuleRemoved, Rule: &event.Rule{RuleID: "r2", Symbol: "EVAL:A"}})
	if len(st.order) != 0 || len(st.series) != 0 {
		t.Fatal("series kept after its last reader was removed")
	}
}

func TestIndicatorStateSurvivesARestart(t *testing.T) {
	rule := indicatorRule("r1", "EVAL:A", `{"indicator":{"name":"rsi","interval":"1min","time_period":3}}`, "gt", `{"value":50}`)
	prices := []float64{10, 11, 12, 11, 13, 12, 9, 8, 12, 15, 14, 16}
	batch := func(id string, from, to int) event.Envelope {
		ticks := make([]event.Tick, 0, to-from)
		for i := from; i < to; i++ {
			ticks = append(ticks, at("EVAL:A", prices[i], i, 0))
		}
		return evalBatch(id, ticks...)
	}

	straight := newEvaluator(nil, nil)
	want := run(straight, rule, batch("b1", 0, len(prices)))

	// The same ticks with a restart in the middle: state goes out through
	// Finish and comes back through New, as the store would carry it.
	first := newEvaluator(nil, nil)
	fx := engine.NewEffects()
	first.Handle(rule, 0, fx)
	first.Handle(batch("b1", 0, 6), 1, fx)
	first.Finish(fx)
	saved := fx.Symbols["EVAL:A"]
	if len(saved.Series) == 0 {
		t.Fatal("Finish did not emit the indicator state")
	}
	active := false
	for _, tr := range fx.Transitions {
		active = tr.Active
	}

	second := newEvaluator(
		[]engine.LoadedRule{{RuleID: "r1", UserID: "u1", Condition: rule.Rule.Condition, Active: map[string]bool{"EVAL:A": active}}},
		map[string]engine.SymbolState{"EVAL:A": saved},
	)
	second.Handle(batch("b2", 6, len(prices)), 2, fx)

	if len(fx.Transitions) != len(want.Transitions) {
		t.Fatalf("with a restart: %d transitions, without: %d", len(fx.Transitions), len(want.Transitions))
	}
	for i := range want.Transitions {
		got, exp := fx.Transitions[i], want.Transitions[i]
		if got.Active != exp.Active || !got.TriggeredAt.Equal(exp.TriggeredAt) {
			t.Fatalf("transition %d differs: %+v vs %+v", i, got, exp)
		}
	}
	a, b := second.symbols["EVAL:A"].series["rsi:1min:time_period=3"], straight.symbols["EVAL:A"].series["rsi:1min:time_period=3"]
	if math.Abs(a.cur-b.cur) > 1e-9 || a.curOK != b.curOK {
		t.Fatalf("RSI after restart %v, without %v", a.cur, b.cur)
	}
}

func TestFinishOnlyReportsSymbolsWhoseIndicatorsChanged(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := engine.NewEffects()
	e.Handle(indicatorRule("r1", "EVAL:A", sma3, "gt", value8), 0, fx)
	e.Handle(evalBatch("b1", at("EVAL:A", 10, 0, 0), at("EVAL:A", 11, 0, 30)), 1, fx)
	e.Finish(fx)
	if fx.Symbols["EVAL:A"].Series != nil {
		t.Fatal("indicator state reported although no candle closed")
	}
}

// clock is a settable time for the evaluator.
type clock struct{ now time.Time }

func (c *clock) at(minute, second int) {
	c.now = t0.Add(time.Duration(minute)*time.Minute + time.Duration(second)*time.Second)
}

func warmEvaluator(minute, second int) (*Evaluator, *clock) {
	c := &clock{}
	c.at(minute, second)
	e := New(nil, nil, slog.New(slog.NewTextHandler(io.Discard, nil)), Options{Warm: true, Now: func() time.Time { return c.now }})
	return e, c
}

// minutes builds history candles: closes[i] is the close of minute from+i.
func minutes(from int, closes ...float64) []engine.Candle {
	out := make([]engine.Candle, len(closes))
	for i, c := range closes {
		out[i] = engine.Candle{Start: t0.Add(time.Duration(from+i) * time.Minute), Close: c}
	}
	return out
}

func TestMarketSymbolWaitsForHistoryThenContinuesFromTicks(t *testing.T) {
	// The rule arrives during minute 10.
	e, clk := warmEvaluator(10, 20)
	run(e,
		indicatorRule("r1", "BTC/USD", sma3, "gt", value8),
		indicatorRule("r2", "BTC/USD", price, "lt", sma3),
	)
	requests := e.TakeWarmRequests()
	if len(requests) != 1 || requests[0] != (engine.WarmRequest{Symbol: "BTC/USD", Interval: "1min"}) {
		t.Fatalf("requests = %+v, want one for the symbol and interval", requests)
	}
	if again := e.TakeWarmRequests(); len(again) != 0 {
		t.Fatalf("the same history was requested twice: %+v", again)
	}

	// Ticks keep coming while the history loads: minute 10 closes at 40.
	fx := run(e, liveTicks(at("BTC/USD", 30, 10, 30)), liveTicks(at("BTC/USD", 40, 10, 50)), liveTicks(at("BTC/USD", 41, 11, 5)))
	if _, ok := smaOf(e, "BTC/USD"); ok || len(fx.Transitions) != 0 {
		t.Fatal("the indicator has a value before its history arrived")
	}

	// History arrives during minute 11 and ends with minute 10 as the market
	// saw it; the engine's own close of minute 10 must not be added on top.
	clk.at(11, 10)
	if e.ApplyWarmup(requests[0], minutes(7, 10, 20, 30, 40)) {
		t.Fatal("history that reaches the last closed candle was asked for again")
	}
	if got, ok := smaOf(e, "BTC/USD"); !ok || got != 30 {
		t.Fatalf("after warm-up SMA = %v (ok %v), want (20+30+40)/3 = 30", got, ok)
	}

	// Minute 11 closes at 41 on the next minute's first tick.
	fx = run(e, liveTicks(at("BTC/USD", 50, 12, 1)))
	if got, _ := smaOf(e, "BTC/USD"); got != 37 {
		t.Fatalf("SMA = %v, want (30+40+41)/3 = 37", got)
	}
	if fired := firings(fx); len(fired) != 1 || fired[0].RuleID != "r1" {
		t.Fatalf("firings = %+v, want the rule comparing SMA with 8", fired)
	}
}

func TestOwnCandlesFillWhatHistoryDoesNotReach(t *testing.T) {
	e, clk := warmEvaluator(10, 20)
	run(e, indicatorRule("r1", "BTC/USD", sma3, "gt", value8))
	request := e.TakeWarmRequests()[0]

	// The engine closes minutes 10 and 11 itself while history loads.
	run(e, liveTicks(at("BTC/USD", 40, 10, 50)), liveTicks(at("BTC/USD", 41, 11, 5)), liveTicks(at("BTC/USD", 45, 12, 5)))

	// History fetched in minute 12 reaches minute 11, but an open candle for
	// minute 12 came with it and must be ignored.
	clk.at(12, 10)
	if e.ApplyWarmup(request, minutes(8, 20, 30, 39, 42, 999)) {
		t.Fatal("asked again although history reaches minute 11")
	}
	// Minutes 9, 10, 11 from history: the engine's own 40 and 41 give way.
	if got, _ := smaOf(e, "BTC/USD"); got != 37 {
		t.Fatalf("SMA = %v, want (30+39+42)/3 = 37", got)
	}
	run(e, liveTicks(at("BTC/USD", 50, 13, 1)))
	if got, _ := smaOf(e, "BTC/USD"); got != 42 {
		t.Fatalf("SMA = %v, want (39+42+45)/3 = 42", got)
	}
}

// The market publishes a closed candle late. History that stops short of the
// candle that just closed would leave a hole next to the engine's own
// candles, so it is fetched again.
func TestLaggingHistoryIsFetchedAgain(t *testing.T) {
	e, clk := warmEvaluator(11, 17)
	// The symbol is already streaming for other rules: last tick in minute 11.
	e.symbols["BTC/USD"] = &symbolState{hasTick: true, lastTick: t0.Add(11 * time.Minute), price: 70}
	run(e, indicatorRule("r1", "BTC/USD", sma3, "gt", value8))
	request := e.TakeWarmRequests()[0]

	clk.at(11, 22)
	if !e.ApplyWarmup(request, minutes(7, 10, 20, 30)) {
		t.Fatal("history ending at minute 9 was accepted during minute 11: minute 10 would be lost")
	}
	if _, ok := smaOf(e, "BTC/USD"); ok {
		t.Fatal("the indicator has a value from incomplete history")
	}

	run(e, liveTicks(at("BTC/USD", 71, 11, 40)))
	clk.at(11, 45)
	if e.ApplyWarmup(request, minutes(7, 10, 20, 30, 40)) {
		t.Fatal("history now reaches minute 10 and must be accepted")
	}
	if got, _ := smaOf(e, "BTC/USD"); got != 30 {
		t.Fatalf("SMA = %v, want (20+30+40)/3 = 30", got)
	}
	run(e, liveTicks(at("BTC/USD", 80, 12, 0)))
	if got, _ := smaOf(e, "BTC/USD"); got != 47 {
		t.Fatalf("SMA = %v, want (30+40+71)/3 = 47: minute 11 closed at its last tick", got)
	}
}

func TestClosedMarketIsAcceptedAfterAFewAttempts(t *testing.T) {
	e, _ := warmEvaluator(600, 0)
	run(e, indicatorRule("r1", "AAPL", sma3, "gt", value8))
	request := e.TakeWarmRequests()[0]

	// The last candles are hours old and no newer one will ever come.
	history := minutes(7, 10, 20, 30)
	for attempt := 1; attempt < maxWarmAttempts; attempt++ {
		if !e.ApplyWarmup(request, history) {
			t.Fatalf("attempt %d: accepted too early", attempt)
		}
	}
	if e.ApplyWarmup(request, history) {
		t.Fatal("still asking after the last attempt: the indicator would never get a value")
	}
	if got, ok := smaOf(e, "AAPL"); !ok || got != 20 {
		t.Fatalf("SMA = %v (ok %v), want 20 from the history there is", got, ok)
	}
}

func TestCandleCoveredByHistoryIsNotFedAgainAfterARestart(t *testing.T) {
	e, clk := warmEvaluator(10, 20)
	// The symbol's last tick is from minute 9; nothing has arrived since.
	e.symbols["BTC/USD"] = &symbolState{hasTick: true, lastTick: t0.Add(9 * time.Minute), price: 30}
	rule := indicatorRule("r1", "BTC/USD", sma3, "gt", value8)
	fx := engine.NewEffects()
	e.Handle(rule, 0, fx)
	e.ApplyWarmup(e.TakeWarmRequests()[0], minutes(7, 10, 20, 30))
	e.Finish(fx)

	restarted := New(
		[]engine.LoadedRule{{RuleID: "r1", UserID: "u1", Condition: rule.Rule.Condition, Active: map[string]bool{"BTC/USD": true}}},
		map[string]engine.SymbolState{"BTC/USD": fx.Symbols["BTC/USD"]},
		slog.New(slog.NewTextHandler(io.Discard, nil)), Options{Warm: true, Now: func() time.Time { return clk.now }},
	)
	if len(restarted.TakeWarmRequests()) != 0 {
		t.Fatal("fresh state was thrown away for a new warm-up")
	}
	// The tick that ends minute 9 must not feed its close a second time.
	run(restarted, liveTicks(at("BTC/USD", 60, 10, 40)))
	if got, _ := smaOf(restarted, "BTC/USD"); got != 20 {
		t.Fatalf("SMA = %v, want it unchanged at 20", got)
	}
	run(restarted, liveTicks(at("BTC/USD", 70, 11, 1)))
	if got, _ := smaOf(restarted, "BTC/USD"); got != 110.0/3 {
		t.Fatalf("SMA = %v, want (20+30+60)/3", got)
	}
}

func TestEvalSymbolNeverWaitsForHistory(t *testing.T) {
	e, _ := warmEvaluator(0, 0)
	run(e, indicatorRule("r1", "EVAL:A", sma3, "gt", value8))
	if requests := e.TakeWarmRequests(); len(requests) != 0 {
		t.Fatalf("history requested for an EVAL symbol: %+v", requests)
	}
	run(e, evalBatch("b1", at("EVAL:A", 10, 0, 0), at("EVAL:A", 12, 1, 0), at("EVAL:A", 20, 2, 0), at("EVAL:A", 1, 3, 0)))
	if got, ok := smaOf(e, "EVAL:A"); !ok || got != 14 {
		t.Fatalf("SMA = %v (ok %v), want 14 from the engine's own candles", got, ok)
	}
}
