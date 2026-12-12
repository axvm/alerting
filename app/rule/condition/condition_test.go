package condition

import (
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

type values map[string]float64

func (v values) Lookup(key string) (float64, bool) {
	value, ok := v[key]
	return value, ok
}

func mustParse(t *testing.T, raw string) *Condition {
	t.Helper()
	c, err := Parse(json.RawMessage(raw))
	if err != nil {
		t.Fatalf("Parse(%s): %v", raw, err)
	}
	return c
}

func TestParseRejectsWithPath(t *testing.T) {
	cases := []struct {
		name, raw, path, reason string
	}{
		{"unknown operator", `{"left":{"price":{}},"op":"between","right":{"value":1}}`, "condition.op", `unknown operator "between"`},
		{"unknown operand", `{"left":{"vibes":{}},"op":"gt","right":{"value":1}}`, "condition.left", `unknown operand "vibes"`},
		{"missing right", `{"left":{"price":{}},"op":"gt"}`, "condition.right", "required"},
		{"missing everything", `{}`, "condition.left", "required"},
		{"unsupported interval", `{"left":{"indicator":{"name":"rsi","interval":"13min","time_period":14}},"op":"lt","right":{"value":30}}`,
			"condition.left.indicator.interval", `unsupported interval "13min"`},
		{"unsupported indicator", `{"left":{"indicator":{"name":"adx","interval":"5min"}},"op":"lt","right":{"value":30}}`,
			"condition.left.indicator.name", `unsupported indicator "adx"; supported: bbands, ema, macd, roc, rsi, sma`},
		{"bad indicator parameter", `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":0}},"op":"lt","right":{"value":30}}`,
			"condition.left.indicator.time_period", "must be an integer from 1 to"},
		{"unknown indicator parameter", `{"left":{"indicator":{"name":"rsi","interval":"5min","period":14}},"op":"lt","right":{"value":30}}`,
			"condition.left.indicator.period", "rsi has no such parameter"},
		{"indicator without name", `{"left":{"indicator":{"interval":"5min"}},"op":"lt","right":{"value":30}}`, "condition.left.indicator.name", "required"},
		{"value is a string", `{"left":{"price":{}},"op":"gt","right":{"value":"1"}}`, "condition.right.value", "must be a number"},
		{"price with parameters", `{"left":{"price":{"x":1}},"op":"gt","right":{"value":1}}`, "condition.left.price", "takes no parameters"},
		{"two operands in one side", `{"left":{"price":{},"value":1},"op":"gt","right":{"value":1}}`, "condition.left", "exactly one key"},
		{"empty all", `{"all":[]}`, "condition.all", "non-empty array"},
		{"all with a sibling key", `{"all":[{"left":{"price":{}},"op":"gt","right":{"value":1}}],"op":"gt"}`, "condition", `"all" must be the only key`},
		{"error deep inside", `{"all":[{"any":[{"left":{"price":{}},"op":"gt","right":{"value":1}},{"left":{"price":{}},"op":"nope","right":{"value":1}}]}]}`,
			"condition.all[0].any[1].op", "unknown operator"},
		{"unknown key in comparison", `{"left":{"price":{}},"op":"gt","right":{"value":1},"when":"now"}`, "condition.when", "unknown key"},
		{"not an object", `[1,2]`, "condition", "must be a JSON object"},
		{"null", `null`, "condition", "must be a JSON object"},
		{"daily mixed with intraday", `{"all":[
			{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}},
			{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}]}`, "condition", "mixes 1day"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse(json.RawMessage(tc.raw))
			var invalid *Error
			if !errors.As(err, &invalid) {
				t.Fatalf("want *Error, got %v", err)
			}
			if invalid.Path != tc.path || !strings.Contains(invalid.Reason, tc.reason) {
				t.Fatalf("got %q, want path %q with reason containing %q", invalid.Error(), tc.path, tc.reason)
			}
		})
	}
}

func TestParseRejectsTooDeep(t *testing.T) {
	raw := strings.Repeat(`{"all":[`, maxDepth+2) + `{"left":{"price":{}},"op":"gt","right":{"value":1}}` + strings.Repeat(`]}`, maxDepth+2)
	if _, err := Parse(json.RawMessage(raw)); err == nil || !strings.Contains(err.Error(), "nested deeper") {
		t.Fatalf("want a depth error, got %v", err)
	}
}

func TestComparisons(t *testing.T) {
	cases := []struct {
		op         string
		prev, cur  float64
		threshold  float64
		wantResult bool
	}{
		{"gt", 0, 2, 1, true},
		{"gt", 0, 1, 1, false},
		{"gte", 0, 1, 1, true},
		{"lt", 0, 0.5, 1, true},
		{"lt", 0, 1, 1, false},
		{"lte", 0, 1, 1, true},
		{"crosses_above", 0.9, 1.1, 1, true},
		{"crosses_above", 1, 1.1, 1, true},
		{"crosses_above", 1.05, 1.1, 1, false},
		{"crosses_above", 0.9, 1, 1, false},
		{"crosses_below", 1.1, 0.9, 1, true},
		{"crosses_below", 1, 0.9, 1, true},
		{"crosses_below", 0.95, 0.9, 1, false},
		{"crosses_below", 1.1, 1, 1, false},
	}
	for _, tc := range cases {
		raw, _ := json.Marshal(map[string]any{
			"left": map[string]any{"price": map[string]any{}}, "op": tc.op, "right": map[string]any{"value": tc.threshold},
		})
		c := mustParse(t, string(raw))
		got := c.Eval(values{PriceKey: tc.prev}, values{PriceKey: tc.cur})
		if got != tc.wantResult {
			t.Errorf("%s: prev %v, cur %v, threshold %v = %v, want %v", tc.op, tc.prev, tc.cur, tc.threshold, got, tc.wantResult)
		}
	}
}

func TestCrossingNeedsAPreviousValue(t *testing.T) {
	c := mustParse(t, `{"left":{"price":{}},"op":"crosses_above","right":{"value":0}}`)
	if c.Eval(values{}, values{PriceKey: 100}) {
		t.Fatal("a first tick must not count as a crossing")
	}
}

func TestMissingValueMakesComparisonFalse(t *testing.T) {
	c := mustParse(t, `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":100}}`)
	if c.Eval(values{}, values{PriceKey: 1}) {
		t.Fatal("a comparison with an unavailable operand must be false")
	}
	if !c.Eval(values{}, values{"rsi:5min:time_period=14": 40}) {
		t.Fatal("want true once the indicator has a value")
	}
}

func TestGroupsAndNesting(t *testing.T) {
	c := mustParse(t, `{"all":[
		{"any":[
			{"left":{"price":{}},"op":"gt","right":{"value":10}},
			{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}]},
		{"left":{"price":{}},"op":"lt","right":{"value":20}}]}`)

	rsi := "rsi:5min:time_period=14"
	cases := []struct {
		cur  values
		want bool
	}{
		{values{PriceKey: 15, rsi: 50}, true},
		{values{PriceKey: 5, rsi: 20}, true},
		{values{PriceKey: 5, rsi: 50}, false},
		{values{PriceKey: 25, rsi: 20}, false},
	}
	for _, tc := range cases {
		if got := c.Eval(values{}, tc.cur); got != tc.want {
			t.Errorf("Eval(%v) = %v, want %v", tc.cur, got, tc.want)
		}
	}
}

func TestOperandsAreDistinctAndKeyed(t *testing.T) {
	c := mustParse(t, `{"all":[
		{"left":{"price":{}},"op":"gt","right":{"indicator":{"time_period":20,"interval":"1h","name":"sma"}}},
		{"left":{"price":{}},"op":"gt","right":{"indicator":{"name":"sma","interval":"1h","time_period":20}}},
		{"left":{"indicator":{"name":"bbands","interval":"1h","sd":2.5,"ma_type":"SMA"}},"op":"gt","right":{"value":3}}]}`)

	var keys []string
	for _, o := range c.Operands() {
		keys = append(keys, o.Key())
	}
	want := "price,sma:1h:time_period=20,bbands:1h:ma_type=SMA:sd=2.5"
	if got := strings.Join(keys, ","); got != want {
		t.Fatalf("operands = %s, want %s", got, want)
	}

	got := c.Values(values{PriceKey: 7, "sma:1h:time_period=20": 6})
	if len(got) != 2 || got[PriceKey] != 7 || got["sma:1h:time_period=20"] != 6 {
		t.Fatalf("Values = %v", got)
	}
}
