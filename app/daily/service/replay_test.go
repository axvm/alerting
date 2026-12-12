package service

import (
	"encoding/json"
	"errors"
	"os"
	"sort"
	"strings"
	"testing"
	"time"

	"alertengine/app/market"
	"alertengine/app/rule/condition"
)

func parse(t *testing.T, raw string) *condition.Condition {
	t.Helper()
	cond, err := condition.Parse(json.RawMessage(raw))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return cond
}

func candles(closes ...float64) []market.Candle {
	out := make([]market.Candle, len(closes))
	for i, c := range closes {
		out[i] = market.Candle{Start: time.Date(2026, 11, 1+i, 0, 0, 0, 0, time.UTC), Close: c}
	}
	return out
}

func dates(firings []Firing) string {
	var out []string
	for _, f := range firings {
		out = append(out, f.Date.Format("01-02"))
	}
	return strings.Join(out, ",")
}

func replay(t *testing.T, cond string, window int, closes ...float64) []Firing {
	t.Helper()
	c := parse(t, cond)
	days, err := BuildDays(c, candles(closes...), nil)
	if err != nil {
		t.Fatal(err)
	}
	return Replay(c, days, window)
}

const priceAbove10 = `{"left":{"price":{}},"op":"gt","right":{"value":10}}`

func TestReplayFiresWhenTheConditionTurnsTrue(t *testing.T) {
	got := replay(t, priceAbove10, 30, 9, 11, 12, 9, 8, 15, 16)
	if dates(got) != "11-02,11-06" {
		t.Fatalf("fired on %s, want 11-02 and 11-06: once per turn to true", dates(got))
	}
	if got[0].Values["price"] != 11 {
		t.Fatalf("values = %v", got[0].Values)
	}
}

func TestReplayOnlyReportsTheWindow(t *testing.T) {
	// Fires on day 2 and day 6; a window of 3 days covers days 5 to 7.
	got := replay(t, priceAbove10, 3, 9, 11, 12, 9, 8, 15, 16)
	if dates(got) != "11-06" {
		t.Fatalf("fired on %s, want only 11-06", dates(got))
	}
}

func TestDayBeforeTheWindowSetsTheStartingState(t *testing.T) {
	// Already above 10 on the day before the window: staying above is not a
	// new firing.
	if got := replay(t, priceAbove10, 2, 9, 12, 13, 14); len(got) != 0 {
		t.Fatalf("fired on %s although the condition held before the window", dates(got))
	}
	// A crossing between the day before the window and its first day counts.
	crossing := `{"left":{"price":{}},"op":"crosses_above","right":{"value":10}}`
	if got := replay(t, crossing, 2, 8, 9, 12, 13); dates(got) != "11-03" {
		t.Fatalf("fired on %s, want 11-03", dates(got))
	}
}

func TestBuildDaysComputesIndicatorsOverTheWholeHistory(t *testing.T) {
	cond := parse(t, `{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1day","time_period":3}}}`)
	days, err := BuildDays(cond, candles(10, 20, 30, 40), Values{"earnings.earnings.0.eps_actual": 2.1})
	if err != nil {
		t.Fatal(err)
	}
	key := "sma:1day:time_period=3"
	if _, ok := days[1].Values[key]; ok {
		t.Fatal("SMA(3) has a value on the second day")
	}
	if days[0].Values["earnings.earnings.0.eps_actual"] != 2.1 || days[3].Values["earnings.earnings.0.eps_actual"] != 2.1 {
		t.Fatal("a field must have its current value on every day")
	}
	if days[2].Values[key] != 20 || days[3].Values[key] != 30 || days[3].Values["price"] != 40 {
		t.Fatalf("days = %+v", days)
	}
}

func TestBuildDaysRefusesIntradayIndicators(t *testing.T) {
	cond := parse(t, `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}`)
	if _, err := BuildDays(cond, candles(1, 2, 3), nil); !errors.Is(err, ErrNotDaily) {
		t.Fatalf("err = %v, want ErrNotDaily", err)
	}
}

// The public eval cases come with the candles and Twelve Data's own rsi_14
// and sma_20 behind them. Replaying each rule over those values must give
// exactly the expected alerts.
func TestReplayMatchesPublicDailyCases(t *testing.T) {
	rawCandles, err1 := os.ReadFile("../../../evals/public_candles.json")
	rawCases, err2 := os.ReadFile("../../../evals/public_cases.json")
	if err1 != nil || err2 != nil {
		t.Skip("public eval data not available")
	}
	var data struct {
		Candles map[string][]struct {
			Date  string  `json:"date"`
			Close float64 `json:"close"`
			RSI   float64 `json:"rsi_14"`
			SMA   float64 `json:"sma_20"`
		} `json:"candles"`
		Earnings map[string]any `json:"earnings"`
	}
	type dailyCase = struct {
		ID   string `json:"id"`
		Days int    `json:"days"`
		Rule struct {
			Symbols   []string        `json:"symbols"`
			Condition json.RawMessage `json:"condition"`
		} `json:"rule"`
		Expected []struct {
			Symbol string `json:"symbol"`
			Date   string `json:"date"`
		} `json:"expected"`
	}
	var cases struct {
		Daily        []dailyCase `json:"daily"`
		Fundamentals []dailyCase `json:"fundamentals"`
	}
	if err := json.Unmarshal(rawCandles, &data); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(rawCases, &cases); err != nil {
		t.Fatal(err)
	}
	if len(cases.Daily) == 0 || len(cases.Fundamentals) == 0 {
		t.Fatal("no daily or fundamentals cases found")
	}

	for _, tc := range append(cases.Daily, cases.Fundamentals...) {
		t.Run(tc.ID, func(t *testing.T) {
			cond := parse(t, string(tc.Rule.Condition))
			var got, want []string
			for _, symbol := range tc.Rule.Symbols {
				// Fields come from the symbol's /earnings response; a
				// symbol without one, such as an ETF, has none.
				fields := Values{}
				for _, operand := range cond.Operands() {
					if f, ok := operand.(condition.Field); ok {
						if v, ok := f.Resolve(data.Earnings[symbol]); ok {
							fields[f.Key()] = v
						}
					}
				}
				var days []Day
				for _, row := range data.Candles[symbol] {
					date, err := time.Parse("2006-01-02", row.Date)
					if err != nil {
						t.Fatal(err)
					}
					values := Values{"price": row.Close, "rsi:1day:time_period=14": row.RSI, "sma:1day:time_period=20": row.SMA}
					for key, value := range fields {
						values[key] = value
					}
					days = append(days, Day{Date: date, Values: values})
				}
				for _, f := range Replay(cond, days, tc.Days) {
					got = append(got, symbol+" "+f.Date.Format("2006-01-02"))
				}
			}
			for _, e := range tc.Expected {
				want = append(want, e.Symbol+" "+e.Date)
			}
			sort.Strings(got)
			sort.Strings(want)
			if strings.Join(got, "; ") != strings.Join(want, "; ") {
				t.Fatalf("\n got: %v\nwant: %v", got, want)
			}
		})
	}
}
