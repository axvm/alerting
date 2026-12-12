package repository

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"alertengine/app/engine"
	enginerepository "alertengine/app/engine/repository"
	"alertengine/app/platform/postgres/pgtest"
	"alertengine/app/rule"
	rulerepository "alertengine/app/rule/repository"
)

func TestAlertsAreListedPerUserOldestFirstSinceATimeUpToALimit(t *testing.T) {
	pool := pgtest.Open(t)
	ctx := context.Background()
	rules := rulerepository.New(pool)
	for _, rl := range []rule.Rule{
		{ID: "r1", UserID: "u1", Name: "a", Symbols: []string{"BTC/USD", "ETH/USD", "EUR/USD"}, Condition: json.RawMessage(`{}`), Stream: true},
		{ID: "r2", UserID: "u2", Name: "b", Symbols: []string{"BTC/USD"}, Condition: json.RawMessage(`{}`), Stream: true},
	} {
		if err := rules.Create(ctx, rl); err != nil {
			t.Fatal(err)
		}
	}
	triggered := time.Date(2026, 12, 12, 15, 0, 0, 123_000_000, time.UTC)
	store := enginerepository.NewStore(pool)
	before := time.Now().Add(-time.Minute)
	for i, tr := range []engine.Transition{
		{RuleID: "r1", UserID: "u1", Symbol: "BTC/USD"},
		{RuleID: "r1", UserID: "u1", Symbol: "ETH/USD"},
		{RuleID: "r1", UserID: "u1", Symbol: "EUR/USD"},
		{RuleID: "r2", UserID: "u2", Symbol: "BTC/USD"},
	} {
		tr.Active, tr.Seq, tr.TriggeredAt, tr.Values = true, int64(i+1), triggered, map[string]float64{"price": 42.5}
		fx := engine.NewEffects()
		fx.Transitions = []engine.Transition{tr}
		if err := store.Commit(ctx, "events", fx, nil); err != nil {
			t.Fatal(err)
		}
	}

	repo := New(pool)
	mine, err := repo.List(ctx, "u1", before, 100)
	if err != nil || len(mine) != 3 {
		t.Fatalf("u1 has %d alerts, err %v; want 3 and none of u2's", len(mine), err)
	}
	if mine[0].Symbol != "BTC/USD" || mine[1].Symbol != "ETH/USD" || mine[2].Symbol != "EUR/USD" {
		t.Fatalf("alerts are not oldest first: %+v", mine)
	}
	first := mine[0]
	var values map[string]float64
	if err := json.Unmarshal(first.Values, &values); err != nil || values["price"] != 42.5 {
		t.Fatalf("values = %s, err %v", first.Values, err)
	}
	if first.RuleID != "r1" || first.AlertID == "" || !first.TriggeredAt.Equal(triggered) || first.DetectedAt.Before(before) {
		t.Fatalf("alert = %+v; want r1, an id, triggered_at with its milliseconds, detected now", first)
	}
	if mine[0].AlertID == mine[1].AlertID {
		t.Fatal("two alerts share an id")
	}

	if limited, _ := repo.List(ctx, "u1", before, 2); len(limited) != 2 || limited[0].Symbol != "BTC/USD" {
		t.Fatalf("limit 2 returned %+v, want the two oldest", limited)
	}
	if later, _ := repo.List(ctx, "u1", time.Now().Add(time.Minute), 100); len(later) != 0 {
		t.Fatalf("since a future time returned %d alerts", len(later))
	}
	if none, _ := repo.List(ctx, "nobody", before, 100); len(none) != 0 {
		t.Fatalf("an unknown user has %d alerts", len(none))
	}
}
