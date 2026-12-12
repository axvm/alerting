package condition

import (
	"encoding/json"
	"strings"
	"testing"
)

func field(t *testing.T, path string) Field {
	t.Helper()
	c, err := Parse(json.RawMessage(`{"left":{"field":"` + path + `"},"op":"gt","right":{"value":0}}`))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	return c.Operands()[0].(Field)
}

func TestFieldResolvesKeysAndArrayIndexes(t *testing.T) {
	var response any
	raw := `{"meta":{"symbol":"AAPL"},"earnings":[
		{"date":"2026-11-02","eps_estimate":1.98,"eps_actual":2.1,"surprise_prc":6.06},
		{"date":"2026-07-30","eps_estimate":1.89,"eps_actual":null,"surprise_prc":"6.88"}],
		"statistics":{"valuations_metrics":{"trailing_pe":31.5}}}`
	if err := json.Unmarshal([]byte(raw), &response); err != nil {
		t.Fatal(err)
	}

	found := map[string]float64{
		"earnings.earnings.0.surprise_prc":                     6.06,
		"earnings.earnings.1.eps_estimate":                     1.89,
		"earnings.earnings.1.surprise_prc":                     6.88, // a number sent as text
		"statistics.statistics.valuations_metrics.trailing_pe": 31.5,
	}
	for path, want := range found {
		if got, ok := field(t, path).Resolve(response); !ok || got != want {
			t.Errorf("%s = %v (ok %v), want %v", path, got, ok, want)
		}
	}

	missing := []string{
		"earnings.earnings.2.surprise_prc",  // past the end
		"earnings.earnings.-1.surprise_prc", // not an index
		"earnings.earnings.first.eps_actual",
		"earnings.earnings.1.eps_actual", // null
		"earnings.earnings.0.date",       // not a number
		"earnings.earnings.0",            // an object
		"earnings.nothing.0.x",
		"earnings.meta.symbol.deeper",
	}
	for _, path := range missing {
		if got, ok := field(t, path).Resolve(response); ok {
			t.Errorf("%s resolved to %v, want it missing", path, got)
		}
	}
}

func TestFieldKeyIsThePathAsWritten(t *testing.T) {
	f := field(t, "earnings.earnings.0.surprise_prc")
	if f.Key() != "earnings.earnings.0.surprise_prc" || f.Endpoint != "earnings" || strings.Join(f.Path, "/") != "earnings/0/surprise_prc" {
		t.Fatalf("field = %+v", f)
	}
}

func TestFieldMakesARuleDaily(t *testing.T) {
	c, err := Parse(json.RawMessage(`{"all":[
		{"left":{"field":"statistics.valuations_metrics.trailing_pe"},"op":"lt","right":{"value":20}},
		{"left":{"price":{}},"op":"gt","right":{"value":100}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	if !c.Daily() {
		t.Fatal("a rule reading fundamentals must be a daily rule")
	}
}

func TestFieldRejections(t *testing.T) {
	cases := map[string]string{
		`{"field":7}`:                        "must be a string",
		`{"field":""}`:                       "must be a string",
		`{"field":"time_series.values.0"}`:   `unknown endpoint "time_series"`,
		`{"field":"statistics"}`:             "needs a path",
		`{"field":"earnings.earnings..x"}`:   "empty path segment",
		`{"field":"earnings.earnings.0.x."}`: "empty path segment",
	}
	for operand, want := range cases {
		_, err := Parse(json.RawMessage(`{"left":` + operand + `,"op":"gt","right":{"value":0}}`))
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want it to mention %q", operand, err, want)
		}
	}

	mixed := `{"all":[{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"gt","right":{"value":0}},
		{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}]}`
	if _, err := Parse(json.RawMessage(mixed)); err == nil || !strings.Contains(err.Error(), "intraday") {
		t.Errorf("field with an intraday indicator: err = %v", err)
	}
}

func TestNewsRule(t *testing.T) {
	c, err := Parse(json.RawMessage(`{"news":{}}`))
	if err != nil {
		t.Fatal(err)
	}
	if !c.News() || !c.Daily() || len(c.Operands()) != 0 {
		t.Fatalf("news = %v, daily = %v, operands = %v; want a news rule kept off the tick stream", c.News(), c.Daily(), c.Operands())
	}
	if other, _ := Parse(json.RawMessage(`{"left":{"price":{}},"op":"gt","right":{"value":1}}`)); other.News() {
		t.Fatal("a price rule reported as a news rule")
	}

	rejected := map[string]string{
		`{"news":{"contains":"x"}}`: "takes no parameters",
		`{"news":7}`:                "must be a JSON object",
		`{"news":{},"all":[]}`:      "only key",
		`{"all":[{"news":{}}]}`:     "whole condition",
		`{"any":[{"left":{"price":{}},"op":"gt","right":{"value":1}},{"news":{}}]}`: "whole condition",
	}
	for raw, want := range rejected {
		if _, err := Parse(json.RawMessage(raw)); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: err = %v, want it to mention %q", raw, err, want)
		}
	}
}

// The task writes paths both from the top of the response and from inside
// the key named after the endpoint.
func TestFieldPathMayStartInsideTheEndpointsKey(t *testing.T) {
	var response any
	raw := `{"meta":{"symbol":"AAPL"},"statistics":{"valuations_metrics":{"trailing_pe":38.02}},
		"income_statement":[{"sales":100},{"sales":90}]}`
	if err := json.Unmarshal([]byte(raw), &response); err != nil {
		t.Fatal(err)
	}
	found := map[string]float64{
		"statistics.valuations_metrics.trailing_pe":            38.02,
		"statistics.statistics.valuations_metrics.trailing_pe": 38.02,
		"income_statement.income_statement.1.sales":            90,
		"income_statement.1.sales":                             90,
	}
	for path, want := range found {
		if got, ok := field(t, path).Resolve(response); !ok || got != want {
			t.Errorf("%s = %v (ok %v), want %v", path, got, ok, want)
		}
	}
	if got, ok := field(t, "statistics.valuations_metrics.nothing").Resolve(response); ok {
		t.Errorf("a missing key resolved to %v", got)
	}
	if got, ok := field(t, "earnings.earnings.0.surprise_prc").Resolve(response); ok {
		t.Errorf("an endpoint absent from the response resolved to %v", got)
	}
}
