package worker

import (
	"context"
	"log/slog"
	"time"

	"alertengine/app/engine"
)

// History fetches a symbol's recent closed candles at an interval, oldest
// first.
type History func(ctx context.Context, req engine.WarmRequest) ([]engine.Candle, error)

type warmResult struct {
	req     engine.WarmRequest
	candles []engine.Candle
}

// warmer fetches indicator history off the consume loop and hands each
// result back through results. A failed fetch is retried until it succeeds:
// an indicator without history never gets a value.
type warmer struct {
	history    History
	results    chan warmResult
	slots      chan struct{}
	retryAfter time.Duration
	// catchUp is how long to wait before fetching history that did not
	// reach the last closed candle again.
	catchUp time.Duration
	log     *slog.Logger
}

func newWarmer(history History, log *slog.Logger) *warmer {
	return &warmer{
		history:    history,
		results:    make(chan warmResult, 256),
		slots:      make(chan struct{}, 8),
		retryAfter: 30 * time.Second,
		catchUp:    20 * time.Second,
		log:        log,
	}
}

// request starts fetching in the background, after the given delay, and
// returns at once.
func (w *warmer) request(ctx context.Context, req engine.WarmRequest, delay time.Duration) {
	go func() {
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		for {
			candles, err := w.fetch(ctx, req)
			if err == nil {
				select {
				case w.results <- warmResult{req: req, candles: candles}:
				case <-ctx.Done():
				}
				return
			}
			if ctx.Err() != nil {
				return
			}
			w.log.Warn("indicator history not loaded, will retry", "symbol", req.Symbol, "interval", req.Interval,
				"error", err, "retry_in", w.retryAfter.String())
			select {
			case <-ctx.Done():
				return
			case <-time.After(w.retryAfter):
			}
		}
	}()
}

func (w *warmer) fetch(ctx context.Context, req engine.WarmRequest) ([]engine.Candle, error) {
	select {
	case w.slots <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	defer func() { <-w.slots }()
	return w.history(ctx, req)
}
