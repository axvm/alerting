package worker

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"alertengine/app/engine"
)

func TestWarmerRetriesUntilHistoryLoads(t *testing.T) {
	var calls atomic.Int32
	history := func(_ context.Context, req engine.WarmRequest) ([]engine.Candle, error) {
		if calls.Add(1) < 3 {
			return nil, errors.New("upstream down")
		}
		return []engine.Candle{{Close: 42}}, nil
	}
	w := newWarmer(history, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w.retryAfter = 5 * time.Millisecond

	req := engine.WarmRequest{Symbol: "BTC/USD", Interval: "5min"}
	w.request(context.Background(), req, 0)

	select {
	case result := <-w.results:
		if result.req != req || len(result.candles) != 1 || result.candles[0].Close != 42 {
			t.Fatalf("result = %+v", result)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("no result")
	}
	if calls.Load() != 3 {
		t.Fatalf("%d calls, want 3: two failures and the success", calls.Load())
	}
	select {
	case extra := <-w.results:
		t.Fatalf("a second result for one request: %+v", extra)
	case <-time.After(30 * time.Millisecond):
	}
}

func TestWarmerStopsWithTheContext(t *testing.T) {
	var calls atomic.Int32
	history := func(context.Context, engine.WarmRequest) ([]engine.Candle, error) {
		calls.Add(1)
		return nil, errors.New("upstream down")
	}
	w := newWarmer(history, slog.New(slog.NewTextHandler(io.Discard, nil)))
	w.retryAfter = 5 * time.Millisecond

	ctx, cancel := context.WithCancel(context.Background())
	w.request(ctx, engine.WarmRequest{Symbol: "BTC/USD", Interval: "5min"}, 0)
	time.Sleep(30 * time.Millisecond)
	cancel()
	time.Sleep(20 * time.Millisecond)
	seen := calls.Load()
	time.Sleep(40 * time.Millisecond)
	if calls.Load() != seen {
		t.Fatalf("still fetching after the context was cancelled: %d then %d", seen, calls.Load())
	}
}
