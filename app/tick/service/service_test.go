package service

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"alertengine/app/event"
)

func TestParseRejects(t *testing.T) {
	cases := []struct {
		name, body, reason string
	}{
		{"broken JSON", `{"ticks": [`, "not a valid ticks request"},
		{"no ticks key", `{}`, "ticks: required"},
		{"missing symbol", `{"ticks": [{"price": 1, "timestamp": "2026-12-12T15:00:00Z"}]}`, "ticks[0].symbol: required"},
		{"live symbol", `{"ticks": [{"symbol": "BTC/USD", "price": 1, "timestamp": "2026-12-12T15:00:00Z"}]}`, `ticks[0].symbol: "BTC/USD" does not start with EVAL:`},
		{"missing price", `{"ticks": [{"symbol": "EVAL:A", "timestamp": "2026-12-12T15:00:00Z"}]}`, "ticks[0].price: required"},
		{"price as string", `{"ticks": [{"symbol": "EVAL:A", "price": "1", "timestamp": "2026-12-12T15:00:00Z"}]}`, "not a valid ticks request"},
		{"missing timestamp", `{"ticks": [{"symbol": "EVAL:A", "price": 1}]}`, "ticks[0].timestamp: required"},
		{"bad timestamp in the second tick", `{"ticks": [
			{"symbol": "EVAL:A", "price": 1, "timestamp": "2026-12-12T15:00:00Z"},
			{"symbol": "EVAL:A", "price": 1, "timestamp": "yesterday"}]}`, `ticks[1].timestamp: "yesterday" is not an RFC 3339 time`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := Parse([]byte(tc.body))
			var invalid *ValidationError
			if !errors.As(err, &invalid) || !strings.Contains(invalid.Reason, tc.reason) {
				t.Fatalf("got %v, want a ValidationError containing %q", err, tc.reason)
			}
		})
	}
}

func TestParseKeepsSubSecondTimeInUTC(t *testing.T) {
	ticks, err := Parse([]byte(`{"ticks": [{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T19:00:00.120+04:00"}]}`))
	if err != nil {
		t.Fatal(err)
	}
	want := time.Date(2026, 12, 12, 15, 0, 0, 120_000_000, time.UTC)
	if len(ticks) != 1 || !ticks[0].Timestamp.Equal(want) || ticks[0].Timestamp.Location() != time.UTC || ticks[0].Price != 1.0849 {
		t.Fatalf("ticks = %+v", ticks)
	}
}

// fakeEngine answers a published batch after a delay, the way the engine
// does through the store.
type fakeEngine struct {
	mu        sync.Mutex
	delay     time.Duration
	rejection string
	silent    bool
	published []event.Envelope
	ready     map[string]time.Time
}

func (f *fakeEngine) Publish(_ context.Context, envelopes ...event.Envelope) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.published = append(f.published, envelopes...)
	if f.ready == nil {
		f.ready = make(map[string]time.Time)
	}
	for _, e := range envelopes {
		f.ready[e.BatchID] = time.Now().Add(f.delay)
	}
	return nil
}

func (f *fakeEngine) Result(_ context.Context, batchID string) (int, string, bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	at, ok := f.ready[batchID]
	if f.silent || !ok || time.Now().Before(at) {
		return 0, "", false, nil
	}
	if f.rejection != "" {
		return 0, f.rejection, true, nil
	}
	return len(f.published[0].Ticks), "", true, nil
}

const twoTicks = `{"ticks": [
	{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"},
	{"symbol": "EVAL:B", "price": 1.0852, "timestamp": "2026-12-12T15:00:00.480Z"}]}`

func TestSubmitWaitsForTheEngine(t *testing.T) {
	engine := &fakeEngine{delay: 20 * time.Millisecond}
	svc := New(engine, engine, time.Second)

	accepted, err := svc.Submit(context.Background(), []byte(twoTicks))
	if err != nil || accepted != 2 {
		t.Fatalf("Submit = %d, %v", accepted, err)
	}
	if len(engine.published) != 1 || engine.published[0].BatchID == "" || len(engine.published[0].Ticks) != 2 {
		t.Fatalf("want the request published as one batch, got %+v", engine.published)
	}
}

func TestSubmitReportsTheEnginesRejection(t *testing.T) {
	engine := &fakeEngine{rejection: "ticks[1]: EVAL:A timestamp ... is before the previous tick"}
	svc := New(engine, engine, time.Second)

	_, err := svc.Submit(context.Background(), []byte(twoTicks))
	var invalid *ValidationError
	if !errors.As(err, &invalid) || invalid.Reason != engine.rejection {
		t.Fatalf("got %v, want the engine's reason as a ValidationError", err)
	}
}

func TestSubmitGivesUpWhenTheEngineIsSilent(t *testing.T) {
	engine := &fakeEngine{silent: true}
	svc := New(engine, engine, 30*time.Millisecond)

	if _, err := svc.Submit(context.Background(), []byte(twoTicks)); !errors.Is(err, ErrNotConfirmed) {
		t.Fatalf("got %v, want ErrNotConfirmed", err)
	}
}

func TestSubmitEmptyBatchPublishesNothing(t *testing.T) {
	engine := &fakeEngine{}
	svc := New(engine, engine, time.Second)

	accepted, err := svc.Submit(context.Background(), []byte(`{"ticks": []}`))
	if err != nil || accepted != 0 || len(engine.published) != 0 {
		t.Fatalf("Submit = %d, %v, published %d", accepted, err, len(engine.published))
	}
}
