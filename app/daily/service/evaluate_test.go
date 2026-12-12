package service

import (
	"testing"
)

func evaluate(t *testing.T, cond string, active bool, seq int64, closes ...float64) ([]Step, int64) {
	t.Helper()
	c := parse(t, cond)
	days, err := BuildDays(c, candles(closes...), nil)
	if err != nil {
		t.Fatal(err)
	}
	return Evaluate(c, days, active, seq)
}

// candles() starts on 2026-11-01; this is that day's number.
var firstDay = DayNumber(candles(0)[0].Start)

func TestNewDailyRuleStartsAtTheNewestCandle(t *testing.T) {
	// Above 10 on days 2 and 4; only day 4, the newest, counts for a new rule.
	steps, upTo := evaluate(t, priceAbove10, false, -1, 9, 11, 9, 12)
	if len(steps) != 1 || !steps[0].Active || steps[0].Seq != firstDay+3 || steps[0].Values["price"] != 12 {
		t.Fatalf("steps = %+v, want one firing on the newest candle", steps)
	}
	if upTo != firstDay+3 {
		t.Fatalf("evaluated up to %d, want %d", upTo, firstDay+3)
	}

	// A crossing that happened before the newest candle is not replayed.
	crossing := `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`
	if steps, _ := evaluate(t, crossing, false, -1, 9, 11, 12, 13); len(steps) != 0 {
		t.Fatalf("steps = %+v, want none: the newest candle did not cross", steps)
	}
	if steps, _ := evaluate(t, crossing, false, -1, 9, 9, 9, 13); len(steps) != 1 {
		t.Fatalf("steps = %+v, want the crossing on the newest candle", steps)
	}
}

func TestDailyRuleContinuesFromWhereItStopped(t *testing.T) {
	// Evaluated up to day 2 (active). Day 3 falls, day 4 rises, day 5 stays.
	steps, upTo := evaluate(t, priceAbove10, true, firstDay+1, 9, 11, 9, 12, 13)
	if len(steps) != 2 || steps[0].Active || steps[0].Seq != firstDay+2 || !steps[1].Active || steps[1].Seq != firstDay+3 {
		t.Fatalf("steps = %+v, want a re-arm on day 3 and a firing on day 4", steps)
	}
	if steps[0].Values != nil {
		t.Fatal("a re-arm carries no values")
	}
	if upTo != firstDay+4 {
		t.Fatalf("evaluated up to %d, want the last day %d", upTo, firstDay+4)
	}
}

func TestNothingNewChangesNothing(t *testing.T) {
	steps, upTo := evaluate(t, priceAbove10, false, firstDay+3, 9, 11, 9, 12)
	if len(steps) != 0 || upTo != firstDay+3 {
		t.Fatalf("steps = %+v, upTo = %d; want no steps and the same day", steps, upTo)
	}
	// No candles at all, as for a symbol the market does not know.
	if steps, upTo := evaluate(t, priceAbove10, false, -1); len(steps) != 0 || upTo != -1 {
		t.Fatalf("steps = %+v, upTo = %d", steps, upTo)
	}
}

func TestAStillTrueConditionAdvancesWithoutFiringAgain(t *testing.T) {
	steps, upTo := evaluate(t, priceAbove10, true, firstDay+1, 9, 11, 12, 13)
	if len(steps) != 0 || upTo != firstDay+3 {
		t.Fatalf("steps = %+v, upTo = %d; want no firing and progress to the last day", steps, upTo)
	}
}
