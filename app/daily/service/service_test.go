package service

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"alertengine/app/market"
	"alertengine/app/rule"
)

type fakeRules map[string]rule.Rule

func (f fakeRules) Get(_ context.Context, userID, ruleID string) (rule.Rule, bool, error) {
	rl, ok := f[ruleID]
	if !ok || rl.UserID != userID {
		return rule.Rule{}, false, nil
	}
	return rl, true, nil
}

type fakeSource struct {
	calls atomic.Int32
	// fundamentals maps "endpoint symbol" to a response; a missing entry
	// is answered as the API answers a symbol it has no data for.
	fundamentals     map[string]string
	fundamentalCalls atomic.Int32
	delay            time.Duration
	candles          map[string][]market.Candle
	err              error
}

func (f *fakeSource) TimeSeries(_ context.Context, symbol, interval string, size int, _ market.Priority) ([]market.Candle, error) {
	f.calls.Add(1)
	time.Sleep(f.delay)
	if f.err != nil {
		return nil, f.err
	}
	if interval != "1day" || size != historySize {
		return nil, errors.New("unexpected request")
	}
	return f.candles[symbol], nil
}

func (f *fakeSource) Fundamentals(_ context.Context, endpoint, symbol string, _ market.Priority) (json.RawMessage, error) {
	f.fundamentalCalls.Add(1)
	time.Sleep(f.delay)
	if f.err != nil {
		return nil, f.err
	}
	body, ok := f.fundamentals[endpoint+" "+symbol]
	if !ok {
		return nil, &market.APIError{Code: 404, Message: "no data for " + symbol}
	}
	return json.RawMessage(body), nil
}

type memoryCache struct {
	bodies    map[string][]byte
	bodyTimes map[string]time.Time
	mu        sync.Mutex
	fetched   map[string]time.Time
	candles   map[string][]market.Candle
}

func newMemoryCache() *memoryCache {
	return &memoryCache{fetched: map[string]time.Time{}, candles: map[string][]market.Candle{},
		bodies: map[string][]byte{}, bodyTimes: map[string]time.Time{}}
}

func (m *memoryCache) Fundamentals(_ context.Context, symbol, endpoint string) ([]byte, time.Time, bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	body, ok := m.bodies[endpoint+" "+symbol]
	return body, m.bodyTimes[endpoint+" "+symbol], ok, nil
}

func (m *memoryCache) SaveFundamentals(_ context.Context, symbol, endpoint string, body []byte, at time.Time) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bodies[endpoint+" "+symbol], m.bodyTimes[endpoint+" "+symbol] = body, at
	return nil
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

var noon = time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)

func day(d int, closePrice float64) market.Candle {
	return market.Candle{Start: time.Date(2026, 12, d, 0, 0, 0, 0, time.UTC), Close: closePrice}
}

func newService(rules fakeRules, source *fakeSource) (*Service, *memoryCache) {
	cache := newMemoryCache()
	svc := New(rules, source, cache)
	svc.now = func() time.Time { return noon }
	return svc, cache
}

func TestCandlesDropTodaysOpenCandle(t *testing.T) {
	source := &fakeSource{candles: map[string][]market.Candle{"BTC/USD": {day(10, 1), day(11, 2), day(12, 3)}}}
	svc, _ := newService(nil, source)

	got, err := svc.Candles(context.Background(), "BTC/USD", market.Interactive)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[1].Close != 2 {
		t.Fatalf("candles = %+v, want the two closed days without today's", got)
	}
}

func TestCandlesAreFetchedOnceADay(t *testing.T) {
	source := &fakeSource{candles: map[string][]market.Candle{"AAPL": {day(10, 1), day(11, 2)}}}
	svc, _ := newService(nil, source)
	ctx := context.Background()

	for range 3 {
		if _, err := svc.Candles(ctx, "AAPL", market.Interactive); err != nil {
			t.Fatal(err)
		}
	}
	if source.calls.Load() != 1 {
		t.Fatalf("%d calls for three reads on one day, want 1", source.calls.Load())
	}

	svc.now = func() time.Time { return noon.Add(24 * time.Hour) }
	if _, err := svc.Candles(ctx, "AAPL", market.Interactive); err != nil {
		t.Fatal(err)
	}
	if source.calls.Load() != 2 {
		t.Fatalf("%d calls after the day changed, want 2", source.calls.Load())
	}
}

func TestConcurrentReadersShareOneFetch(t *testing.T) {
	source := &fakeSource{delay: 50 * time.Millisecond, candles: map[string][]market.Candle{"AAPL": {day(10, 1), day(11, 2)}}}
	svc, _ := newService(nil, source)

	var wg sync.WaitGroup
	for range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if got, err := svc.Candles(context.Background(), "AAPL", market.Interactive); err != nil || len(got) != 2 {
				t.Errorf("Candles = %v, %v", got, err)
			}
		}()
	}
	wg.Wait()
	if source.calls.Load() != 1 {
		t.Fatalf("%d calls for 20 concurrent readers, want 1 credit", source.calls.Load())
	}
}

func TestFailedFetchIsNotCached(t *testing.T) {
	source := &fakeSource{err: errors.New("upstream down")}
	svc, _ := newService(nil, source)
	if _, err := svc.Candles(context.Background(), "AAPL", market.Interactive); err == nil {
		t.Fatal("want the error")
	}
	source.err = nil
	source.candles = map[string][]market.Candle{"AAPL": {day(11, 2)}}
	if got, err := svc.Candles(context.Background(), "AAPL", market.Interactive); err != nil || len(got) != 1 {
		t.Fatalf("after recovery: %v, %v", got, err)
	}
}

func storedRule(userID string, symbols []string, cond string) rule.Rule {
	return rule.Rule{ID: "r1", UserID: userID, Symbols: symbols, Condition: json.RawMessage(cond)}
}

func TestBacktestCoversEverySymbolInOrder(t *testing.T) {
	rules := fakeRules{"r1": storedRule("u1", []string{"AAPL", "MSFT"}, priceAbove10)}
	source := &fakeSource{candles: map[string][]market.Candle{
		"AAPL": {day(8, 9), day(9, 11), day(10, 9), day(11, 12)},
		"MSFT": {day(8, 9), day(9, 9), day(10, 20), day(11, 21)},
	}}
	svc, _ := newService(rules, source)

	alerts, err := svc.Backtest(context.Background(), "u1", "r1", 30)
	if err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, a := range alerts {
		got = append(got, a.Symbol+" "+a.Date.Format("01-02"))
	}
	want := []string{"AAPL 12-09", "AAPL 12-11", "MSFT 12-10"}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("alerts = %v, want %v", got, want)
	}
}

func TestBacktestErrors(t *testing.T) {
	intraday := `{"left":{"indicator":{"name":"rsi","interval":"5min","time_period":14}},"op":"lt","right":{"value":30}}`
	rules := fakeRules{"r1": storedRule("u1", []string{"AAPL"}, priceAbove10), "r2": storedRule("u1", []string{"AAPL"}, intraday)}
	upstream := errors.New("upstream down")
	source := &fakeSource{err: upstream}
	svc, _ := newService(rules, source)
	ctx := context.Background()

	if _, err := svc.Backtest(ctx, "someone-else", "r1", 30); !errors.Is(err, ErrRuleNotFound) {
		t.Errorf("another user's rule: %v, want ErrRuleNotFound", err)
	}
	if _, err := svc.Backtest(ctx, "u1", "r2", 30); !errors.Is(err, ErrNotDaily) {
		t.Errorf("intraday rule: %v, want ErrNotDaily", err)
	}
	if source.calls.Load() != 0 {
		t.Errorf("%d market calls spent on requests that could not succeed", source.calls.Load())
	}
	if _, err := svc.Backtest(ctx, "u1", "r1", 30); !errors.Is(err, upstream) {
		t.Errorf("upstream failure: %v, want it passed through", err)
	}
}

const (
	aaplEarnings = `{"earnings":[{"eps_estimate":1.98,"eps_actual":2.1,"surprise_prc":6.06}],"status":"ok"}`
	msftEarnings = `{"earnings":[{"eps_estimate":3.1,"eps_actual":3.2,"surprise_prc":3.2}],"status":"ok"}`
)

func TestBacktestGatesOnAFieldPerSymbol(t *testing.T) {
	cond := `{"all":[
		{"left":{"field":"earnings.earnings.0.surprise_prc"},"op":"lt","right":{"value":5}},
		{"left":{"field":"earnings.earnings.0.eps_actual"},"op":"gt","right":{"field":"earnings.earnings.0.eps_estimate"}},
		{"left":{"price":{}},"op":"gt","right":{"value":10}}]}`
	rules := fakeRules{"r1": storedRule("u1", []string{"AAPL", "MSFT", "SPY"}, cond)}
	rising := []market.Candle{day(8, 9), day(9, 11), day(10, 12)}
	source := &fakeSource{
		candles:      map[string][]market.Candle{"AAPL": rising, "MSFT": rising, "SPY": rising},
		fundamentals: map[string]string{"earnings AAPL": aaplEarnings, "earnings MSFT": msftEarnings},
	}
	svc, _ := newService(rules, source)

	alerts, err := svc.Backtest(context.Background(), "u1", "r1", 30)
	if err != nil {
		t.Fatal(err)
	}
	// AAPL's surprise is above 5, SPY has no earnings at all: only MSFT.
	if len(alerts) != 1 || alerts[0].Symbol != "MSFT" || alerts[0].Date != day(9, 0).Start {
		t.Fatalf("alerts = %+v, want one for MSFT on 12-09", alerts)
	}
	if alerts[0].Values["earnings.earnings.0.surprise_prc"] != 3.2 || alerts[0].Values["price"] != 11 {
		t.Fatalf("values = %v, want the field and the price that fired", alerts[0].Values)
	}
	if source.fundamentalCalls.Load() != 3 {
		t.Fatalf("%d fundamentals calls, want 3: one per symbol although the rule reads three fields", source.fundamentalCalls.Load())
	}
}

func TestFundamentalsAreFetchedOnceADayEvenWhenThereIsNoData(t *testing.T) {
	source := &fakeSource{fundamentals: map[string]string{"earnings AAPL": aaplEarnings}}
	svc, _ := newService(nil, source)
	ctx := context.Background()

	for range 3 {
		if got, err := svc.Fundamentals(ctx, "AAPL", "earnings", market.Interactive); err != nil || got == nil {
			t.Fatalf("AAPL: %v, %v", got, err)
		}
		if got, err := svc.Fundamentals(ctx, "SPY", "earnings", market.Interactive); err != nil || got != nil {
			t.Fatalf("SPY: %v, %v; want no data and no error", got, err)
		}
	}
	if source.fundamentalCalls.Load() != 2 {
		t.Fatalf("%d calls, want 2: one per symbol for the day", source.fundamentalCalls.Load())
	}

	svc.now = func() time.Time { return noon.Add(24 * time.Hour) }
	if _, err := svc.Fundamentals(ctx, "AAPL", "earnings", market.Interactive); err != nil {
		t.Fatal(err)
	}
	if source.fundamentalCalls.Load() != 3 {
		t.Fatalf("%d calls after the day changed, want 3: fundamentals must be no older than a day", source.fundamentalCalls.Load())
	}
}

func TestFundamentalsFailureIsPassedOnAndNotCached(t *testing.T) {
	upstream := errors.New("upstream down")
	source := &fakeSource{err: upstream}
	svc, _ := newService(nil, source)
	if _, err := svc.Fundamentals(context.Background(), "AAPL", "earnings", market.Interactive); !errors.Is(err, upstream) {
		t.Fatalf("err = %v", err)
	}
	source.err = nil
	source.fundamentals = map[string]string{"earnings AAPL": aaplEarnings}
	if got, err := svc.Fundamentals(context.Background(), "AAPL", "earnings", market.Interactive); err != nil || got == nil {
		t.Fatalf("after recovery: %v, %v", got, err)
	}
}
