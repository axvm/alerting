package repository

import (
	"context"
	"encoding/json"
	"slices"
	"testing"

	"alertengine/app/platform/postgres/pgtest"
	"alertengine/app/rule"
)

func TestRulesAreStoredListedAndDeletedPerUser(t *testing.T) {
	pool := pgtest.Open(t)
	repo := New(pool)
	ctx := context.Background()
	cond := json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"value":1}}`)

	for _, rl := range []rule.Rule{
		{ID: "r1", UserID: "u1", Name: "first", Symbols: []string{"BTC/USD", "ETH/USD"}, Condition: cond, Stream: true},
		{ID: "r2", UserID: "u1", Name: "second", Symbols: []string{"AAPL"}, Condition: cond},
		{ID: "r3", UserID: "u2", Name: "theirs", Symbols: []string{"BTC/USD"}, Condition: cond, Stream: true},
	} {
		if err := repo.Create(ctx, rl); err != nil {
			t.Fatal(err)
		}
	}

	mine, err := repo.List(ctx, "u1")
	if err != nil || len(mine) != 2 || mine[0].ID != "r1" || mine[1].ID != "r2" {
		t.Fatalf("u1's rules = %+v, err %v; want r1 then r2", mine, err)
	}
	if !slices.Equal(mine[0].Symbols, []string{"BTC/USD", "ETH/USD"}) || mine[0].Name != "first" || !mine[0].Stream || mine[1].Stream {
		t.Fatalf("rules came back changed: %+v", mine)
	}
	var back, sent any
	if json.Unmarshal(mine[0].Condition, &back) != nil || json.Unmarshal(cond, &sent) != nil {
		t.Fatalf("condition is not JSON: %s", mine[0].Condition)
	}

	// Another user's rule is neither visible nor deletable.
	if _, found, err := repo.Get(ctx, "u1", "r3"); err != nil || found {
		t.Fatalf("u1 sees u2's rule: found %v, err %v", found, err)
	}
	if _, found, err := repo.Delete(ctx, "u1", "r3"); err != nil || found {
		t.Fatalf("u1 deleted u2's rule: found %v, err %v", found, err)
	}
	if got, found, err := repo.Get(ctx, "u2", "r3"); err != nil || !found || got.ID != "r3" {
		t.Fatalf("u2's rule: %+v, found %v, err %v", got, found, err)
	}

	symbols, found, err := repo.Delete(ctx, "u1", "r1")
	slices.Sort(symbols)
	if err != nil || !found || !slices.Equal(symbols, []string{"BTC/USD", "ETH/USD"}) {
		t.Fatalf("delete r1: symbols %v, found %v, err %v", symbols, found, err)
	}
	if _, found, _ := repo.Delete(ctx, "u1", "r1"); found {
		t.Fatal("r1 was deleted twice")
	}
	var states int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM rule_state WHERE rule_id = 'r1'`).Scan(&states); err != nil || states != 0 {
		t.Fatalf("%d state rows left for the deleted rule, err %v", states, err)
	}
	if left, _ := repo.List(ctx, "u1"); len(left) != 1 || left[0].ID != "r2" {
		t.Fatalf("after the delete u1 has %+v, want r2 alone", left)
	}
}

func TestARuleIdCannotBeStoredTwice(t *testing.T) {
	repo := New(pgtest.Open(t))
	ctx := context.Background()
	rl := rule.Rule{ID: "r1", UserID: "u1", Name: "n", Symbols: []string{"AAPL"}, Condition: json.RawMessage(`{}`)}
	if err := repo.Create(ctx, rl); err != nil {
		t.Fatal(err)
	}
	if err := repo.Create(ctx, rl); err == nil {
		t.Fatal("the same rule id was stored twice")
	}
}
