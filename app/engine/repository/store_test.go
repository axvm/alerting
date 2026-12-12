package repository

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"alertengine/app/engine"
	"alertengine/app/platform/postgres/pgtest"
	"alertengine/app/rule"
	rulerepository "alertengine/app/rule/repository"
)

var at = time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)

func everything(string) bool { return true }

func addRule(t *testing.T, pool *pgxpool.Pool, id string, stream bool, symbols ...string) {
	t.Helper()
	err := rulerepository.New(pool).Create(context.Background(), rule.Rule{
		ID: id, UserID: "u1", Name: id, Symbols: symbols, Stream: stream,
		Condition: json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"value":1}}`),
	})
	if err != nil {
		t.Fatal(err)
	}
}

func fire(ruleID, symbol string, seq int64) engine.Transition {
	return engine.Transition{RuleID: ruleID, UserID: "u1", Symbol: symbol, Active: true, Seq: seq,
		TriggeredAt: at, Values: map[string]float64{"price": 2}}
}

func rearm(ruleID, symbol string, seq int64) engine.Transition {
	return engine.Transition{RuleID: ruleID, UserID: "u1", Symbol: symbol, Seq: seq}
}

func commit(t *testing.T, store *Store, next map[int32]int64, transitions ...engine.Transition) {
	t.Helper()
	fx := engine.NewEffects()
	fx.Transitions = transitions
	if err := store.Commit(context.Background(), "events", fx, next); err != nil {
		t.Fatal(err)
	}
}

func alertCount(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM alerts`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

// A crash between evaluating a batch and learning that its commit went
// through makes the engine evaluate the batch again. The second commit must
// change nothing.
func TestTheSameFiringCommittedTwiceIsOneAlert(t *testing.T) {
	pool := pgtest.Open(t)
	store := NewStore(pool)
	addRule(t, pool, "r1", true, "BTC/USD")

	commit(t, store, map[int32]int64{0: 6}, fire("r1", "BTC/USD", 5_000_000))
	commit(t, store, map[int32]int64{0: 6}, fire("r1", "BTC/USD", 5_000_000))
	if n := alertCount(t, pool); n != 1 {
		t.Fatalf("%d alerts after the same firing was committed twice, want 1", n)
	}
}

func TestARuleFiresAgainOnlyAfterItWasRearmed(t *testing.T) {
	pool := pgtest.Open(t)
	store := NewStore(pool)
	addRule(t, pool, "r1", true, "BTC/USD")

	commit(t, store, nil, fire("r1", "BTC/USD", 10))
	// Still active: a later "firing" is not a new alert.
	commit(t, store, nil, fire("r1", "BTC/USD", 20))
	if n := alertCount(t, pool); n != 1 {
		t.Fatalf("%d alerts while the rule stayed active, want 1", n)
	}
	commit(t, store, nil, rearm("r1", "BTC/USD", 30))
	// A replay of something older than the re-arm must not fire.
	commit(t, store, nil, fire("r1", "BTC/USD", 20))
	if n := alertCount(t, pool); n != 1 {
		t.Fatalf("%d alerts after replaying a firing older than the re-arm, want 1", n)
	}
	commit(t, store, nil, fire("r1", "BTC/USD", 40))
	if n := alertCount(t, pool); n != 2 {
		t.Fatalf("%d alerts after re-arm and a new firing, want 2", n)
	}

	rules, err := store.LoadRules(context.Background(), everything)
	if err != nil || len(rules) != 1 || !rules[0].Active["BTC/USD"] {
		t.Fatalf("loaded %+v, err %v; want r1 active on BTC/USD", rules, err)
	}
}

// Two engines that read the same partition by mistake evaluate the same
// tick. Whatever the interleaving, the firing is recorded once.
func TestTwoEnginesCommittingTheSameFiringMakeOneAlert(t *testing.T) {
	pool := pgtest.Open(t)
	addRule(t, pool, "r1", true, "BTC/USD", "ETH/USD")

	var wg sync.WaitGroup
	for range 8 {
		wg.Go(func() {
			store := NewStore(pool)
			fx := engine.NewEffects()
			fx.Transitions = []engine.Transition{fire("r1", "BTC/USD", 7), fire("r1", "ETH/USD", 7)}
			if err := store.Commit(context.Background(), "events", fx, map[int32]int64{3: 8}); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	if n := alertCount(t, pool); n != 2 {
		t.Fatalf("%d alerts from 8 concurrent commits of two firings, want 2", n)
	}
}

func TestOffsetsAndSymbolStateComeBackAsCommitted(t *testing.T) {
	pool := pgtest.Open(t)
	store := NewStore(pool)
	ctx := context.Background()

	fx := engine.NewEffects()
	fx.Symbols["BTC/USD"] = engine.SymbolState{LastTick: at, Price: 101.5, Series: json.RawMessage(`{"k":1}`)}
	fx.Symbols["EUR/USD"] = engine.SymbolState{LastTick: at, Price: 1.08}
	if err := store.Commit(ctx, "events", fx, map[int32]int64{0: 10, 4: 77}); err != nil {
		t.Fatal(err)
	}
	// A later batch without series keeps the stored series.
	fx = engine.NewEffects()
	fx.Symbols["BTC/USD"] = engine.SymbolState{LastTick: at.Add(time.Second), Price: 102}
	if err := store.Commit(ctx, "events", fx, map[int32]int64{0: 11}); err != nil {
		t.Fatal(err)
	}

	next, err := store.LoadOffsets(ctx, "events")
	if err != nil || len(next) != 2 || next[0] != 11 || next[4] != 77 {
		t.Fatalf("offsets = %v, err %v; want 0:11 4:77", next, err)
	}
	if other, _ := store.LoadOffsets(ctx, "other"); len(other) != 0 {
		t.Fatalf("another topic has offsets %v", other)
	}

	symbols, err := store.LoadSymbols(ctx, everything)
	if err != nil {
		t.Fatal(err)
	}
	btc := symbols["BTC/USD"]
	if btc.Price != 102 || !btc.LastTick.Equal(at.Add(time.Second)) || !strings.Contains(string(btc.Series), `"k"`) {
		t.Fatalf("BTC/USD = %+v (series %s); want the new price and the old series", btc, btc.Series)
	}
	if len(symbols) != 2 || symbols["EUR/USD"].Price != 1.08 {
		t.Fatalf("symbols = %+v", symbols)
	}
}

func TestAnEngineLoadsOnlyItsOwnSymbolsAndOnlyStreamRules(t *testing.T) {
	pool := pgtest.Open(t)
	store := NewStore(pool)
	ctx := context.Background()
	addRule(t, pool, "r1", true, "BTC/USD", "ETH/USD")
	addRule(t, pool, "r2", true, "ETH/USD")
	addRule(t, pool, "r3", false, "BTC/USD")

	fx := engine.NewEffects()
	fx.Symbols["BTC/USD"] = engine.SymbolState{LastTick: at, Price: 1}
	fx.Symbols["ETH/USD"] = engine.SymbolState{LastTick: at, Price: 2}
	if err := store.Commit(ctx, "events", fx, nil); err != nil {
		t.Fatal(err)
	}

	onlyBTC := func(symbol string) bool { return symbol == "BTC/USD" }
	rules, err := store.LoadRules(ctx, onlyBTC)
	if err != nil {
		t.Fatal(err)
	}
	if len(rules) != 1 || rules[0].RuleID != "r1" || len(rules[0].Active) != 1 {
		t.Fatalf("rules = %+v; want r1 on BTC/USD alone: r2 is another engine's, r3 is a daily rule", rules)
	}
	if _, has := rules[0].Active["BTC/USD"]; !has {
		t.Fatalf("r1 was loaded without BTC/USD: %+v", rules[0])
	}
	symbols, err := store.LoadSymbols(ctx, onlyBTC)
	if err != nil || len(symbols) != 1 || symbols["BTC/USD"].Price != 1 {
		t.Fatalf("symbols = %+v, err %v; want BTC/USD alone", symbols, err)
	}
}

// A deleted rule has no state row, so a firing the engine still had in
// flight leaves no alert behind.
func TestAFiringOfADeletedRuleIsDropped(t *testing.T) {
	pool := pgtest.Open(t)
	store := NewStore(pool)
	addRule(t, pool, "r1", true, "BTC/USD")
	if _, found, err := rulerepository.New(pool).Delete(context.Background(), "u1", "r1"); err != nil || !found {
		t.Fatalf("delete: found %v, err %v", found, err)
	}
	commit(t, store, nil, fire("r1", "BTC/USD", 10))
	if n := alertCount(t, pool); n != 0 {
		t.Fatalf("%d alerts for a deleted rule, want 0", n)
	}
}
