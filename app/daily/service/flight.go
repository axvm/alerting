package service

import (
	"context"
	"sync"
)

// flights lets concurrent callers asking for the same key share one fetch,
// so that a burst of requests for a symbol spends its credits once.
type flights[T any] struct {
	mu       sync.Mutex
	inFlight map[string]*flight[T]
}

type flight[T any] struct {
	done  chan struct{}
	value T
	err   error
}

// do returns the result of fetch for key, starting it unless one is already
// running. The fetch outlives the caller that started it: others may be
// waiting on it, and its result is worth caching anyway.
func (f *flights[T]) do(ctx context.Context, key string, fetch func(ctx context.Context) (T, error)) (T, error) {
	f.mu.Lock()
	if f.inFlight == nil {
		f.inFlight = make(map[string]*flight[T])
	}
	call := f.inFlight[key]
	if call == nil {
		call = &flight[T]{done: make(chan struct{})}
		f.inFlight[key] = call
		go func() {
			call.value, call.err = fetch(context.WithoutCancel(ctx))
			f.mu.Lock()
			delete(f.inFlight, key)
			f.mu.Unlock()
			close(call.done)
		}()
	}
	f.mu.Unlock()

	select {
	case <-call.done:
		return call.value, call.err
	case <-ctx.Done():
		var zero T
		return zero, ctx.Err()
	}
}
