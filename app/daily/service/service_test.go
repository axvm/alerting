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
	calls   atomic.Int32
	delay   time.Duration
	candles map[string][]market.Candle
	err     error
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

type memoryCache struct {
	mu      sync.Mutex
	fetched map[string]time.Time
	candles map[string][]market.Candle
}

func newMemoryCache() *memoryCache {
	return &memoryCache{fetched: map[string]time.Time{}, candles: map[string][]market.Candle{}}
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
