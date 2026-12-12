package controller

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"alertengine/app/daily/service"
	"alertengine/app/market"
	"alertengine/app/platform/httpserver"
	"alertengine/app/rule"
)

const (
	priceAbove10 = `{"left":{"price":{}},"op":"gt","right":{"value":10}}`
	intradayRSI  = `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}`
)

// fakeRules finds a rule by id for its own user only, as the store does.
type fakeRules struct {
	rules map[string]rule.Rule
	err   error
}

func (f fakeRules) Get(_ context.Context, userID, ruleID string) (rule.Rule, bool, error) {
	if f.err != nil {
		return rule.Rule{}, false, f.err
	}
	rl, ok := f.rules[ruleID]
	if !ok || rl.UserID != userID {
		return rule.Rule{}, false, nil
	}
	return rl, true, nil
}

// fakeMarket serves daily candles per symbol, or fails every call with err.
type fakeMarket struct {
	candles map[string][]market.Candle
	err     error
}

func (f fakeMarket) TimeSeries(_ context.Context, symbol, _ string, _ int, _ market.Priority) ([]market.Candle, error) {
	if f.err != nil {
		return nil, f.err
	}
	return f.candles[symbol], nil
}

func (f fakeMarket) Fundamentals(_ context.Context, endpoint, symbol string, _ market.Priority) (json.RawMessage, error) {
	return nil, fmt.Errorf("unexpected fundamentals call: %s %s", endpoint, symbol)
}

// memoryCache is the candle cache in memory; a backtest loads its symbols
// concurrently.
type memoryCache struct {
	mu      sync.Mutex
	fetched map[string]time.Time
	candles map[string][]market.Candle
}

func (m *memoryCache) FetchedAt(_ context.Context, symbol string) (time.Time, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	at, ok := m.fetched[symbol]
	return at, ok, nil
}

func (m *memoryCache) Candles(_ context.Context, symbol string) ([]market.Candle, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.candles[symbol], nil
}

func (m *memoryCache) Save(_ context.Context, symbol string, candles []market.Candle, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.candles[symbol], m.fetched[symbol] = candles, at
	return nil
}

func (m *memoryCache) Fundamentals(context.Context, string, string) ([]byte, time.Time, bool, error) {
	return nil, time.Time{}, false, nil
}

func (m *memoryCache) SaveFundamentals(context.Context, string, string, []byte, time.Time) error {
	return nil
}

// closes are daily candles from 1 November 2026 on, one per close: all in
// the past, so none is today's still open candle.
func closes(prices ...float64) []market.Candle {
	out := make([]market.Candle, len(prices))
	for i, price := range prices {
		out[i] = market.Candle{Start: time.Date(2026, 11, 1+i, 0, 0, 0, 0, time.UTC), Close: price}
	}
	return out
}

func get(rules fakeRules, source fakeMarket, path string) *httptest.ResponseRecorder {
	cache := &memoryCache{fetched: map[string]time.Time{}, candles: map[string][]market.Candle{}}
	router := httpserver.NewRouter(slog.New(slog.NewTextHandler(io.Discard, nil)))
	New(service.New(rules, source, cache)).Register(router)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

// fields decodes a JSON object response and fails unless it has exactly the
// wanted keys.
func fields(t *testing.T, rec *httptest.ResponseRecorder, keys ...string) map[string]json.RawMessage {
	t.Helper()
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("Content-Type %q, want application/json; body %s", got, rec.Body)
	}
	var out map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("body %q is not a JSON object: %v", rec.Body, err)
	}
	if len(out) != len(keys) {
		t.Fatalf("body %s, want an object with exactly the keys %v", rec.Body, keys)
	}
	for _, key := range keys {
		if _, ok := out[key]; !ok {
			t.Fatalf("body %s has no %q, want exactly the keys %v", rec.Body, key, keys)
		}
	}
	return out
}

func errorReason(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var reason string
	if err := json.Unmarshal(fields(t, rec, "error")["error"], &reason); err != nil || reason == "" {
		t.Fatalf("body %s, want {\"error\": \"<what is wrong>\"}", rec.Body)
	}
	return reason
}

type firing struct {
	Symbol      string             `json:"symbol"`
	TriggeredAt string             `json:"triggered_at"`
	Values      map[string]float64 `json:"values"`
}

// firings decodes a 200 backtest response.
func firings(t *testing.T, rec *httptest.ResponseRecorder) []firing {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	var out []firing
	if err := json.Unmarshal(fields(t, rec, "alerts")["alerts"], &out); err != nil {
		t.Fatalf("alerts in %s is not an array of firings: %v", rec.Body, err)
	}
	return out
}

func summary(got []firing) string {
	parts := make([]string, 0, len(got))
	for _, f := range got {
		parts = append(parts, f.Symbol+" "+f.TriggeredAt)
	}
	return strings.Join(parts, ", ")
}

func oneRule(symbols ...string) fakeRules {
	return fakeRules{rules: map[string]rule.Rule{
		"r1": {ID: "r1", UserID: "u1", Symbols: symbols, Condition: json.RawMessage(priceAbove10)},
	}}
}

func TestBacktestAnswersTheFiringsBySymbolThenDate(t *testing.T) {
	source := fakeMarket{candles: map[string][]market.Candle{
		"AAPL": closes(9, 11, 9, 12),
		"MSFT": closes(9, 9, 20, 21),
	}}

	rec := get(oneRule("AAPL", "MSFT"), source, "/users/u1/rules/r1/backtest")

	got := firings(t, rec)
	if want := "AAPL 2026-11-02, AAPL 2026-11-04, MSFT 2026-11-03"; summary(got) != want {
		t.Fatalf("fired on %s, want %s: dates as YYYY-MM-DD, by symbol then date", summary(got), want)
	}
	if len(got[0].Values) != 1 || got[0].Values["price"] != 11 {
		t.Fatalf("values of the first firing = %v, want the price 11 that fired it", got[0].Values)
	}
	var raw []map[string]json.RawMessage
	if err := json.Unmarshal(fields(t, rec, "alerts")["alerts"], &raw); err != nil {
		t.Fatal(err)
	}
	if len(raw[0]) != 3 {
		t.Fatalf("a firing has the keys of %v, want exactly symbol, triggered_at and values", raw[0])
	}
}

func TestBacktestWithoutFiringsIsAnEmptyArray(t *testing.T) {
	rec := get(oneRule("AAPL"), fakeMarket{candles: map[string][]market.Candle{"AAPL": closes(1, 2, 3)}}, "/users/u1/rules/r1/backtest")

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	if got := string(fields(t, rec, "alerts")["alerts"]); got != "[]" {
		t.Fatalf("alerts = %s, want [] and not null", got)
	}
}

func TestDaysBoundsTheReplayAndDefaultsTo30(t *testing.T) {
	// 40 trading days: the price is above 10 on the 2nd day only, and again
	// from the 38th day on.
	prices := make([]float64, 40)
	for i := range prices {
		prices[i] = 9
	}
	prices[1], prices[37], prices[38], prices[39] = 11, 15, 16, 17
	source := fakeMarket{candles: map[string][]market.Candle{"AAPL": closes(prices...)}}

	cases := []struct {
		query, want string
	}{
		{"", "AAPL 2026-12-08"},
		{"?days=30", "AAPL 2026-12-08"},
		{"?days=400", "AAPL 2026-11-02, AAPL 2026-12-08"},
		{"?days=39", "AAPL 2026-11-02, AAPL 2026-12-08"},
		{"?days=3", "AAPL 2026-12-08"},
		{"?days=1", ""},
	}
	for _, tc := range cases {
		t.Run("query "+tc.query, func(t *testing.T) {
			rec := get(oneRule("AAPL"), source, "/users/u1/rules/r1/backtest"+tc.query)

			if got := summary(firings(t, rec)); got != tc.want {
				t.Fatalf("fired on %q, want %q", got, tc.want)
			}
		})
	}
}

func TestABadDaysIs400(t *testing.T) {
	for _, raw := range []string{"0", "-5", "401", "thirty", "1.5"} {
		t.Run(raw, func(t *testing.T) {
			// The rule does not exist: a bad parameter is refused before
			// anything is looked up.
			rec := get(fakeRules{}, fakeMarket{}, "/users/u1/rules/r1/backtest?days="+raw)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status %d, body %s, want 400", rec.Code, rec.Body)
			}
			reason := errorReason(t, rec)
			if !strings.HasPrefix(reason, "days: ") || !strings.Contains(reason, "1 to 400") || !strings.Contains(reason, `"`+raw+`"`) {
				t.Fatalf("error %q, want it to name the parameter days, its range 1 to 400 and the value %q", reason, raw)
			}
		})
	}
}

func TestBacktestAnswers404ForARuleTheUserDoesNotHave(t *testing.T) {
	source := fakeMarket{candles: map[string][]market.Candle{"AAPL": closes(9, 11)}}
	for name, path := range map[string]string{
		"a rule that does not exist": "/users/u1/rules/r_missing/backtest",
		"another user's rule":        "/users/u2/rules/r1/backtest",
	} {
		t.Run(name, func(t *testing.T) {
			rec := get(oneRule("AAPL"), source, path)

			if rec.Code != http.StatusNotFound {
				t.Fatalf("status %d, body %s, want 404", rec.Code, rec.Body)
			}
			ruleID := strings.Split(path, "/")[4]
			if reason := errorReason(t, rec); !strings.Contains(reason, ruleID) {
				t.Fatalf("error %q, want it to name the rule %s", reason, ruleID)
			}
		})
	}
}

func TestBacktestOfAnIntradayRuleIs400(t *testing.T) {
	rules := fakeRules{rules: map[string]rule.Rule{
		"r1": {ID: "r1", UserID: "u1", Symbols: []string{"AAPL"}, Condition: json.RawMessage(intradayRSI)},
	}}

	rec := get(rules, fakeMarket{}, "/users/u1/rules/r1/backtest")

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d, body %s, want 400", rec.Code, rec.Body)
	}
	if reason := errorReason(t, rec); reason != service.ErrNotDaily.Error() {
		t.Fatalf("error %q, want %q", reason, service.ErrNotDaily)
	}
}

func TestMarketFailuresMapToStatuses(t *testing.T) {
	cases := []struct {
		name   string
		err    error
		status int
		reason string
		hidden string
	}{
		{"no API key", market.ErrNoAPIKey, http.StatusServiceUnavailable, market.ErrNoAPIKey.Error(), ""},
		{"the market does not know the symbol", &market.APIError{Code: 404, Message: "symbol AAPL not found"}, http.StatusBadRequest, "market data refused the request: AAPL: twelve data: 404 symbol AAPL not found", ""},
		{"the market refuses the request", &market.APIError{Code: 400, Message: "bad symbol"}, http.StatusBadRequest, "market data refused the request: ", ""},
		{"the market fails", &market.APIError{Code: 500, Message: "upstream exploded"}, http.StatusBadGateway, "market data is unavailable right now, try again", "exploded"},
		{"the network fails", errors.New("dial tcp 10.0.0.1: connection refused"), http.StatusBadGateway, "market data is unavailable right now, try again", "10.0.0.1"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := get(oneRule("AAPL"), fakeMarket{err: tc.err}, "/users/u1/rules/r1/backtest")

			if rec.Code != tc.status {
				t.Fatalf("status %d, body %s, want %d", rec.Code, rec.Body, tc.status)
			}
			reason := errorReason(t, rec)
			if !strings.Contains(reason, tc.reason) {
				t.Fatalf("error %q, want it to contain %q", reason, tc.reason)
			}
			if tc.hidden != "" && strings.Contains(reason, tc.hidden) {
				t.Fatalf("error %q leaks the cause %q", reason, tc.hidden)
			}
		})
	}
}

func TestARuleLookupFailureIs502(t *testing.T) {
	// The controller has no separate answer for a failing store: every
	// failure that is not the caller's is reported as market data being
	// unavailable, without the cause.
	rec := get(fakeRules{err: errors.New("pg: connection refused")}, fakeMarket{}, "/users/u1/rules/r1/backtest")

	if rec.Code != http.StatusBadGateway {
		t.Fatalf("status %d, body %s, want 502", rec.Code, rec.Body)
	}
	if reason := errorReason(t, rec); strings.Contains(reason, "pg:") {
		t.Fatalf("error %q leaks the cause", reason)
	}
}
