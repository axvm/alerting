// Package service takes eval ticks from the API to the engine and back.
package service

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"alertengine/app/event"
)

// ErrNotConfirmed means the engine did not report on the ticks in time. They
// may still be applied later.
var ErrNotConfirmed = errors.New("the engine did not confirm the ticks in time; they may still be applied")

// ValidationError is a request the caller must fix; Reason says how.
type ValidationError struct {
	Reason string
}

func (e *ValidationError) Error() string { return e.Reason }

func invalid(format string, args ...any) *ValidationError {
	return &ValidationError{Reason: fmt.Sprintf(format, args...)}
}

// Publisher writes a message to the events topic.
type Publisher interface {
	Publish(ctx context.Context, envelopes ...event.Envelope) error
}

// Results reads what the engine recorded for a batch.
type Results interface {
	Result(ctx context.Context, batchID string) (accepted int, rejection string, found bool, err error)
}

// Service submits eval ticks. They travel the same topic as live ticks and
// are applied by the same engine code; the only difference is that the
// caller waits for the outcome.
type Service struct {
	publisher Publisher
	results   Results
	wait      time.Duration
	poll      time.Duration
}

// New returns a service that waits up to wait for the engine's answer.
func New(publisher Publisher, results Results, wait time.Duration) *Service {
	return &Service{publisher: publisher, results: results, wait: wait, poll: 2 * time.Millisecond}
}

// Submit validates body, publishes its ticks as one batch and returns how
// many were applied once the engine has checked them against every rule and
// saved the alerts. A request the caller must fix, including one the engine
// refuses because a tick goes back in time, is a *ValidationError and
// applies no tick.
func (s *Service) Submit(ctx context.Context, body []byte) (int, error) {
	ticks, err := Parse(body)
	if err != nil {
		return 0, err
	}
	if len(ticks) == 0 {
		return 0, nil
	}

	batchID, err := newBatchID()
	if err != nil {
		return 0, err
	}
	if err := s.publisher.Publish(ctx, event.Envelope{Type: event.TypeTicks, BatchID: batchID, Ticks: ticks}); err != nil {
		return 0, err
	}

	ctx, cancel := context.WithTimeout(ctx, s.wait)
	defer cancel()
	ticker := time.NewTicker(s.poll)
	defer ticker.Stop()
	for {
		accepted, rejection, found, err := s.results.Result(ctx, batchID)
		switch {
		case err != nil && ctx.Err() != nil:
			return 0, ErrNotConfirmed
		case err != nil:
			return 0, err
		case found && rejection != "":
			return 0, invalid("%s", rejection)
		case found:
			return accepted, nil
		}
		select {
		case <-ctx.Done():
			return 0, ErrNotConfirmed
		case <-ticker.C:
		}
	}
}

// Parse validates an eval ticks body: {"ticks": [{"symbol", "price",
// "timestamp"}]}. Order is not checked here: only the engine knows a
// symbol's previous tick.
func Parse(body []byte) ([]event.Tick, error) {
	var request struct {
		Ticks *[]struct {
			Symbol    *string  `json:"symbol"`
			Price     *float64 `json:"price"`
			Timestamp *string  `json:"timestamp"`
		} `json:"ticks"`
	}
	if err := json.Unmarshal(body, &request); err != nil {
		return nil, invalid("body is not a valid ticks request: %v", err)
	}
	if request.Ticks == nil {
		return nil, invalid(`ticks: required, an array of {"symbol", "price", "timestamp"}`)
	}
	if len(*request.Ticks) > event.MaxTicksPerMessage {
		return nil, invalid("ticks: more than %d ticks in one request", event.MaxTicksPerMessage)
	}

	ticks := make([]event.Tick, 0, len(*request.Ticks))
	for i, raw := range *request.Ticks {
		switch {
		case raw.Symbol == nil || *raw.Symbol == "":
			return nil, invalid("ticks[%d].symbol: required", i)
		case !strings.HasPrefix(*raw.Symbol, event.EvalPrefix):
			return nil, invalid("ticks[%d].symbol: %q does not start with %s; this endpoint only feeds %s symbols", i, *raw.Symbol, event.EvalPrefix, event.EvalPrefix)
		case raw.Price == nil:
			return nil, invalid("ticks[%d].price: required, a number", i)
		case math.IsNaN(*raw.Price) || math.IsInf(*raw.Price, 0):
			return nil, invalid("ticks[%d].price: must be a finite number", i)
		case raw.Timestamp == nil:
			return nil, invalid("ticks[%d].timestamp: required, an RFC 3339 time", i)
		}
		timestamp, err := time.Parse(time.RFC3339Nano, *raw.Timestamp)
		if err != nil {
			return nil, invalid("ticks[%d].timestamp: %q is not an RFC 3339 time such as 2026-12-12T15:00:00.120Z", i, *raw.Timestamp)
		}
		ticks = append(ticks, event.Tick{Symbol: *raw.Symbol, Price: *raw.Price, Timestamp: timestamp.UTC()})
	}
	return ticks, nil
}

func newBatchID() (string, error) {
	buf := make([]byte, 12)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate batch id: %w", err)
	}
	return "b_" + hex.EncodeToString(buf), nil
}
