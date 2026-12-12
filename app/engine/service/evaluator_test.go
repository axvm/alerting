package service

import (
	"encoding/json"
	"io"
	"log/slog"
	"strings"
	"testing"
	"time"

	"alertengine/app/engine"
	"alertengine/app/event"
)

var t0 = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

func newEvaluator(rules []engine.LoadedRule, symbols map[string]engine.SymbolState) *Evaluator {
	return New(rules, symbols, slog.New(slog.NewTextHandler(io.Discard, nil)), Options{})
}

func priceRule(id, symbol, op string, threshold float64) event.Envelope {
	cond, _ := json.Marshal(map[string]any{
		"left": map[string]any{"price": map[string]any{}}, "op": op, "right": map[string]any{"value": threshold},
	})
	return event.Envelope{Type: event.TypeRuleAdded, Rule: &event.Rule{RuleID: id, UserID: "u1", Symbol: symbol, Condition: cond}}
}

func tick(symbol string, price float64, afterMillis int) event.Tick {
	return event.Tick{Symbol: symbol, Price: price, Timestamp: t0.Add(time.Duration(afterMillis) * time.Millisecond)}
}

func liveTicks(ticks ...event.Tick) event.Envelope {
	return event.Envelope{Type: event.TypeTicks, Ticks: ticks}
}

func evalBatch(id string, ticks ...event.Tick) event.Envelope {
	return event.Envelope{Type: event.TypeTicks, BatchID: id, Ticks: ticks}
}

// run feeds messages at consecutive offsets and returns everything that
// changed.
func run(e *Evaluator, msgs ...event.Envelope) *engine.Effects {
	fx := engine.NewEffects()
	for offset, msg := range msgs {
		e.Handle(msg, int64(offset), fx)
	}
	return fx
}

func firings(fx *engine.Effects) []engine.Transition {
	var fired []engine.Transition
	for _, tr := range fx.Transitions {
		if tr.Active {
			fired = append(fired, tr)
		}
	}
	return fired
}

func TestAlwaysTrueRuleFiresOnceAndNeverAgain(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		priceRule("r1", "BTC/USD", "gt", 0),
		liveTicks(tick("BTC/USD", 100, 0)),
		liveTicks(tick("BTC/USD", 101, 10)),
		liveTicks(tick("BTC/USD", 102, 20)),
	)
	fired := firings(fx)
	if len(fired) != 1 {
		t.Fatalf("fired %d times, want 1", len(fired))
	}
	if !fired[0].TriggeredAt.Equal(t0) || fired[0].Values["price"] != 100 || fired[0].UserID != "u1" {
		t.Fatalf("firing = %+v", fired[0])
	}
}

func TestRuleFiresAgainOnlyAfterGoingFalse(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		priceRule("r1", "A", "gt", 10),
		liveTicks(tick("A", 11, 0), tick("A", 12, 1), tick("A", 9, 2), tick("A", 8, 3), tick("A", 15, 4)),
	)
	var got []string
	for _, tr := range fx.Transitions {
		got = append(got, tr.TriggeredAt.Format(".000")+map[bool]string{true: " fire", false: " rearm"}[tr.Active])
	}
	want := ".000 fire,.002 rearm,.004 fire"
	if strings.Join(got, ",") != want {
		t.Fatalf("transitions = %v, want %s", got, want)
	}
	if fx.Transitions[0].Seq >= fx.Transitions[1].Seq || fx.Transitions[1].Seq >= fx.Transitions[2].Seq {
		t.Fatalf("sequence numbers are not increasing: %+v", fx.Transitions)
	}
}

func TestCrossingFiresOnlyAtTheCrossing(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		priceRule("r1", "A", "crosses_above", 1.085),
		liveTicks(tick("A", 1.09, 0)),   // first tick above: no previous tick, not a crossing
		liveTicks(tick("A", 1.0849, 1)), // back below
		liveTicks(tick("A", 1.0852, 2)), // crossing
		liveTicks(tick("A", 1.0860, 3)), // still above: not a crossing
	)
	fired := firings(fx)
	if len(fired) != 1 || !fired[0].TriggeredAt.Equal(t0.Add(2*time.Millisecond)) {
		t.Fatalf("firings = %+v, want one at +2ms", fired)
	}
}

func TestTickOnlyChecksRulesOfItsSymbol(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		priceRule("r1", "A", "gt", 0),
		priceRule("r2", "B", "gt", 0),
		liveTicks(tick("A", 1, 0)),
	)
	fired := firings(fx)
	if len(fired) != 1 || fired[0].RuleID != "r1" || fired[0].Symbol != "A" {
		t.Fatalf("firings = %+v", fired)
	}
}

func TestRuleOnSeveralSymbolsKeepsStatePerSymbol(t *testing.T) {
	e := newEvaluator(nil, nil)
	a, b := priceRule("r1", "A", "gt", 0), priceRule("r1", "B", "gt", 0)
	fx := run(e, a, b, liveTicks(tick("A", 1, 0)), liveTicks(tick("B", 1, 1)), liveTicks(tick("A", 2, 2)))
	if fired := firings(fx); len(fired) != 2 || fired[0].Symbol != "A" || fired[1].Symbol != "B" {
		t.Fatalf("firings = %+v", fired)
	}
}

func TestRemovedRuleStopsFiring(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		priceRule("r1", "A", "gt", 0),
		event.Envelope{Type: event.TypeRuleRemoved, Rule: &event.Rule{RuleID: "r1", Symbol: "A"}},
		liveTicks(tick("A", 1, 0)),
	)
	if len(fx.Transitions) != 0 {
		t.Fatalf("a removed rule fired: %+v", fx.Transitions)
	}
	if len(e.rules) != 0 {
		t.Fatalf("compiled rule kept after its last symbol was detached")
	}
}

func TestReplayedRuleAddedKeepsState(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		priceRule("r1", "A", "gt", 0),
		liveTicks(tick("A", 1, 0)),
		priceRule("r1", "A", "gt", 0),
		liveTicks(tick("A", 2, 1)),
	)
	if fired := firings(fx); len(fired) != 1 {
		t.Fatalf("fired %d times, want 1", len(fired))
	}
}

func TestRestoredStatePreventsARepeatAndKeepsCrossings(t *testing.T) {
	cond := priceRule("r1", "A", "gt", 0).Rule.Condition
	cross := priceRule("r2", "A", "crosses_above", 10).Rule.Condition
	e := newEvaluator(
		[]engine.LoadedRule{
			{RuleID: "r1", UserID: "u1", Condition: cond, Active: map[string]bool{"A": true}},
			{RuleID: "r2", UserID: "u1", Condition: cross, Active: map[string]bool{"A": false}},
		},
		map[string]engine.SymbolState{"A": {LastTick: t0, Price: 9}},
	)
	fx := run(e, liveTicks(tick("A", 11, 5)))
	fired := firings(fx)
	if len(fired) != 1 || fired[0].RuleID != "r2" {
		t.Fatalf("firings = %+v, want only the crossing rule: the other already fired before the restart", fired)
	}
}

func TestEvalBatchOutOfOrderIsRejectedWhole(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		priceRule("r1", "EVAL:A", "gt", 0),
		evalBatch("b1", tick("EVAL:A", 1, 100), tick("EVAL:B", 1, 0), tick("EVAL:A", 2, 50)),
	)
	if len(fx.Transitions) != 0 || len(fx.Symbols) != 0 {
		t.Fatalf("a rejected batch changed state: %+v", fx)
	}
	if len(fx.Results) != 1 || fx.Results[0].Accepted != 0 || !strings.HasPrefix(fx.Results[0].Error, "ticks[2]: EVAL:A timestamp 2026-12-12T15:00:00.050Z is before the previous tick") {
		t.Fatalf("result = %+v", fx.Results)
	}

	// Nothing was applied, so the same symbol still accepts an earlier time.
	fx = run(e, evalBatch("b2", tick("EVAL:A", 1, 10)))
	if fx.Results[0].Error != "" || fx.Results[0].Accepted != 1 || len(firings(fx)) != 1 {
		t.Fatalf("follow-up batch: %+v", fx)
	}
}

func TestEvalBatchIsCheckedAgainstStoredState(t *testing.T) {
	e := newEvaluator(nil, map[string]engine.SymbolState{"EVAL:A": {LastTick: t0.Add(time.Second), Price: 1}})
	fx := run(e, evalBatch("b1", tick("EVAL:A", 2, 0)))
	if fx.Results[0].Error == "" {
		t.Fatal("a tick before the stored last tick was accepted")
	}
	fx = run(e, evalBatch("b2", tick("EVAL:A", 2, 1000)))
	if fx.Results[0].Error != "" || fx.Results[0].Accepted != 1 {
		t.Fatalf("a tick at the same time as the last one was rejected: %+v", fx.Results[0])
	}
}

func TestLiveOutOfOrderTickIsDropped(t *testing.T) {
	e := newEvaluator(nil, nil)
	fx := run(e,
		priceRule("r1", "A", "gt", 10),
		liveTicks(tick("A", 5, 100)),
		liveTicks(tick("A", 50, 0)),
	)
	if len(fx.Transitions) != 0 {
		t.Fatalf("an out-of-order live tick fired a rule: %+v", fx.Transitions)
	}
}
