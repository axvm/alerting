package worker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"alertengine/app/engine"
	"alertengine/app/event"
)

const testTopic = "events"

// journal is what the evaluator and the committer were asked to do, in
// order. Both are called from the consume loop only.
type journal struct {
	entries []string
}

func (j *journal) add(format string, args ...any) {
	j.entries = append(j.entries, fmt.Sprintf(format, args...))
}

func (j *journal) String() string { return strings.Join(j.entries, "\n") }

// fakeEvaluator records every call in the journal. Handling a record leaves
// a transition whose Seq is the record's offset, so a commit shows which
// records its effects came from.
type fakeEvaluator struct {
	journal *journal

	// warm is handed out once by TakeWarmRequests.
	warm      []engine.WarmRequest
	warmTaken int
	// again answers successive ApplyWarmup calls; past its end the answer
	// is false.
	again   []bool
	applied []warmResult
}

func (e *fakeEvaluator) Handle(msg event.Envelope, offset int64, fx *engine.Effects) {
	symbol := ""
	switch {
	case msg.Rule != nil:
		symbol = msg.Rule.Symbol
	case len(msg.Ticks) > 0:
		symbol = msg.Ticks[0].Symbol
	}
	e.journal.add("handle %s %s@%d", msg.Type, symbol, offset)
	fx.Transitions = append(fx.Transitions, engine.Transition{Symbol: symbol, Seq: offset})
}

func (e *fakeEvaluator) Finish(*engine.Effects) { e.journal.add("finish") }

func (e *fakeEvaluator) TakeWarmRequests() []engine.WarmRequest {
	e.warmTaken++
	out := e.warm
	e.warm = nil
	return out
}

func (e *fakeEvaluator) ApplyWarmup(req engine.WarmRequest, candles []engine.Candle) bool {
	e.applied = append(e.applied, warmResult{req: req, candles: candles})
	return len(e.applied) <= len(e.again) && e.again[len(e.applied)-1]
}

// commit is one call of the committer.
type commit struct {
	topic string
	seqs  []int64
	next  map[int32]int64
}

// fakeCommitter records every commit. fail, when set, decides the outcome
// of the n-th commit, counting from 1.
type fakeCommitter struct {
	journal *journal
	commits []commit
	fail    func(n int) error
}

func (c *fakeCommitter) Commit(_ context.Context, topic string, fx *engine.Effects, next map[int32]int64) error {
	seqs := make([]int64, 0, len(fx.Transitions))
	for _, tr := range fx.Transitions {
		seqs = append(seqs, tr.Seq)
	}
	c.commits = append(c.commits, commit{topic: topic, seqs: seqs, next: maps.Clone(next)})
	c.journal.add("commit records %v next %v", seqs, sortedOffsets(next))
	if c.fail != nil {
		return c.fail(len(c.commits))
	}
	return nil
}

func sortedOffsets(next map[int32]int64) string {
	parts := make([]string, 0, len(next))
	for _, partition := range slices.Sorted(maps.Keys(next)) {
		parts = append(parts, fmt.Sprintf("%d:%d", partition, next[partition]))
	}
	return strings.Join(parts, " ")
}

// scriptedFetcher answers each poll with the next step of its script. When
// the script is over it polls idle, if set, and otherwise stops the consumer
// the way a shutdown does: it cancels the consumer's context and reports the
// cancellation.
type scriptedFetcher struct {
	steps []func(ctx context.Context) kgo.Fetches
	idle  func(ctx context.Context) kgo.Fetches
	stop  context.CancelFunc
	polls int

	isStopped      bool
	pollsAfterStop int
}

func (f *scriptedFetcher) PollFetches(ctx context.Context) kgo.Fetches {
	f.polls++
	switch {
	case f.polls <= len(f.steps):
		return f.steps[f.polls-1](ctx)
	case f.idle != nil:
		return f.idle(ctx)
	}
	return f.stopped()
}

// stopped cancels the consumer. A consumer that polls again regardless is
// told that the client is closed, which ends its loop, and is counted.
func (f *scriptedFetcher) stopped() kgo.Fetches {
	if f.isStopped {
		f.pollsAfterStop++
		return kgo.NewErrFetch(kgo.ErrClientClosed)
	}
	f.isStopped = true
	f.stop()
	return kgo.NewErrFetch(context.Canceled)
}

func returning(fetches kgo.Fetches) func(context.Context) kgo.Fetches {
	return func(context.Context) kgo.Fetches { return fetches }
}

// record is a record of the events topic carrying msg.
func record(t *testing.T, partition int32, offset int64, msg event.Envelope) *kgo.Record {
	t.Helper()
	value, err := json.Marshal(msg)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: testTopic, Partition: partition, Offset: offset, Value: value}
}

func tick(symbol string) event.Envelope {
	return event.Envelope{Type: event.TypeTicks, Ticks: []event.Tick{
		{Symbol: symbol, Price: 1, Timestamp: time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)},
	}}
}

func ruleAdded(symbol string) event.Envelope {
	return event.Envelope{Type: event.TypeRuleAdded, Rule: &event.Rule{RuleID: "r1", UserID: "u1", Symbol: symbol}}
}

// fetched groups records into one fetch, a partition at a time in the order
// the partitions first appear.
func fetched(records ...*kgo.Record) kgo.Fetches {
	var partitions []kgo.FetchPartition
	for _, rec := range records {
		i := slices.IndexFunc(partitions, func(p kgo.FetchPartition) bool { return p.Partition == rec.Partition })
		if i < 0 {
			partitions = append(partitions, kgo.FetchPartition{Partition: rec.Partition})
			i = len(partitions) - 1
		}
		partitions[i].Records = append(partitions[i].Records, rec)
	}
	return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: testTopic, Partitions: partitions}}}}
}

// syncBuffer is a log sink that may be written from several goroutines.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// loop is a consumer over fakes, ready to run.
type loop struct {
	ctx       context.Context
	cancel    context.CancelFunc
	fetcher   *scriptedFetcher
	evaluator *fakeEvaluator
	committer *fakeCommitter
	journal   *journal
	logs      *syncBuffer
	consumer  *Consumer
}

func newLoop(t *testing.T, history History, steps ...func(context.Context) kgo.Fetches) *loop {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	j := &journal{}
	l := &loop{
		ctx: ctx, cancel: cancel, journal: j, logs: &syncBuffer{},
		fetcher:   &scriptedFetcher{steps: steps, stop: cancel},
		evaluator: &fakeEvaluator{journal: j},
		committer: &fakeCommitter{journal: j},
	}
	log := slog.New(slog.NewTextHandler(l.logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	l.consumer = NewConsumer(l.fetcher, l.evaluator, l.committer, history, testTopic, log)
	return l
}

// run runs the consumer until it returns and fails the test if it does not.
func (l *loop) run(t *testing.T) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- l.consumer.Run(l.ctx) }()
	select {
	case err := <-done:
		if l.fetcher.pollsAfterStop > 0 {
			t.Fatalf("the loop polled %d more times after its context was cancelled", l.fetcher.pollsAfterStop)
		}
		return err
	case <-time.After(30 * time.Second):
		l.cancel()
		t.Fatalf("Run did not return; so far:\n%s", l.journal)
		return nil
	}
}

func (l *loop) wantJournal(t *testing.T, want ...string) {
	t.Helper()
	if !slices.Equal(l.journal.entries, want) {
		t.Fatalf("the loop did:\n%s\nwant:\n%s", l.journal, strings.Join(want, "\n"))
	}
}

func TestAFetchedBatchIsEvaluatedInOrderAndCommittedWithTheNextOffsets(t *testing.T) {
	l := newLoop(t, nil, returning(fetched(
		record(t, 0, 5, ruleAdded("EUR/USD")),
		record(t, 0, 6, tick("EUR/USD")),
		record(t, 3, 40, tick("BTC/USD")),
		record(t, 0, 7, tick("EUR/USD")),
	)))

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil after a clean stop", err)
	}

	l.wantJournal(t,
		"handle rule_added EUR/USD@5",
		"handle ticks EUR/USD@6",
		"handle ticks EUR/USD@7",
		"handle ticks BTC/USD@40",
		"finish",
		"commit records [5 6 7 40] next 0:8 3:41",
	)
	if got := l.committer.commits[0].topic; got != testTopic {
		t.Fatalf("offsets committed for topic %q, want %q", got, testTopic)
	}
}

func TestEachFetchIsCommittedOnItsOwnWithFreshEffects(t *testing.T) {
	l := newLoop(t, nil,
		returning(fetched(record(t, 1, 10, tick("A")), record(t, 1, 11, tick("A")))),
		returning(fetched(record(t, 1, 12, tick("A")), record(t, 2, 0, tick("B")))),
	)

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil after a clean stop", err)
	}

	l.wantJournal(t,
		"handle ticks A@10",
		"handle ticks A@11",
		"finish",
		"commit records [10 11] next 1:12",
		"handle ticks A@12",
		"handle ticks B@0",
		"finish",
		"commit records [12 0] next 1:13 2:1",
	)
}

func TestAnUnreadableRecordIsSkippedAndTheOffsetMovesPastIt(t *testing.T) {
	unknownType, err := json.Marshal(map[string]string{"type": "price_alert"})
	if err != nil {
		t.Fatal(err)
	}
	ruleWithoutRule, err := json.Marshal(map[string]string{"type": event.TypeRuleAdded})
	if err != nil {
		t.Fatal(err)
	}
	l := newLoop(t, nil, returning(fetched(
		record(t, 0, 1, tick("A")),
		&kgo.Record{Topic: testTopic, Partition: 0, Offset: 2, Value: []byte("not json")},
		&kgo.Record{Topic: testTopic, Partition: 0, Offset: 3, Value: unknownType},
		record(t, 0, 4, tick("A")),
		&kgo.Record{Topic: testTopic, Partition: 0, Offset: 5, Value: ruleWithoutRule},
		&kgo.Record{Topic: testTopic, Partition: 4, Offset: 9, Value: nil},
	)))

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil: a record nobody can read must not stop the engine", err)
	}

	// Committing past the unreadable records is what keeps them from being
	// fetched again on every restart.
	l.wantJournal(t,
		"handle ticks A@1",
		"handle ticks A@4",
		"finish",
		"commit records [1 4] next 0:6 4:10",
	)
	logs := l.logs.String()
	for _, where := range []string{"partition=0 offset=2", "partition=0 offset=3", "partition=0 offset=5", "partition=4 offset=9"} {
		if !strings.Contains(logs, "skipped an unreadable record") || !strings.Contains(logs, where) {
			t.Errorf("no warning for the skipped record at %s in the log:\n%s", where, logs)
		}
	}
}

func TestACommitFailureStopsTheLoopWithTheError(t *testing.T) {
	storeDown := errors.New("pg: connection refused")
	l := newLoop(t, nil,
		returning(fetched(record(t, 0, 1, tick("A")))),
		returning(fetched(record(t, 0, 2, tick("A")))),
	)
	l.committer.fail = func(int) error { return storeDown }

	err := l.run(t)

	if !errors.Is(err, storeDown) {
		t.Fatalf("Run = %v, want the commit's error: the state in memory is ahead of the store, so the process must restart", err)
	}
	// Nothing after the failed batch is read, evaluated or committed.
	l.wantJournal(t,
		"handle ticks A@1",
		"finish",
		"commit records [1] next 0:2",
	)
	if l.fetcher.polls != 1 {
		t.Fatalf("%d polls, want 1: no fetch after a failed commit", l.fetcher.polls)
	}
}

func TestACommitInterruptedByShutdownIsNotAnError(t *testing.T) {
	l := newLoop(t, nil, returning(fetched(record(t, 0, 1, tick("A")))))
	l.committer.fail = func(int) error {
		l.cancel()
		return fmt.Errorf("commit: %w", context.Canceled)
	}

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil: the commit failed only because the engine is stopping", err)
	}
	if l.fetcher.polls != 1 {
		t.Fatalf("%d polls, want 1: no fetch after shutdown", l.fetcher.polls)
	}
}

func TestRecordsFetchedWhileStoppingAreNeitherEvaluatedNorCommitted(t *testing.T) {
	l := newLoop(t, nil)
	l.fetcher.steps = append(l.fetcher.steps, func(context.Context) kgo.Fetches {
		l.cancel()
		return fetched(record(t, 0, 1, tick("A")), record(t, 0, 2, tick("A")))
	})

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil after a clean stop", err)
	}

	// The offsets stay where they were, so the next start reads both
	// records again.
	l.wantJournal(t)
}

func TestCancellationStopsAnIdleLoopCleanly(t *testing.T) {
	l := newLoop(t, nil)

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil when the context is cancelled", err)
	}

	l.wantJournal(t)
	if l.fetcher.polls != 1 {
		t.Fatalf("%d polls, want 1", l.fetcher.polls)
	}
}

func TestAClosedClientStopsTheLoopCleanly(t *testing.T) {
	l := newLoop(t, nil,
		returning(kgo.NewErrFetch(kgo.ErrClientClosed)),
		returning(fetched(record(t, 0, 1, tick("A")))),
	)

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil when the client is closed", err)
	}

	l.wantJournal(t)
	if l.fetcher.polls != 1 {
		t.Fatalf("%d polls, want 1: a closed client is not polled again", l.fetcher.polls)
	}
}

func TestAnIdlePollMovesNoOffset(t *testing.T) {
	l := newLoop(t, nil,
		returning(kgo.NewErrFetch(context.DeadlineExceeded)),
		returning(fetched(record(t, 0, 1, tick("A")))),
	)

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil after a clean stop", err)
	}

	// The evaluator still gets its turn on an idle poll; what is committed
	// for it carries no offset.
	l.wantJournal(t,
		"finish",
		"commit records [] next ",
		"handle ticks A@1",
		"finish",
		"commit records [1] next 0:2",
	)
	if logs := l.logs.String(); strings.Contains(logs, "fetch failed") {
		t.Fatalf("a poll that only timed out was logged as a failure:\n%s", logs)
	}
}

func TestAPartitionFetchErrorIsLoggedAndTheOtherPartitionsGoOn(t *testing.T) {
	brokerGone := errors.New("broker 2 is gone")
	fetches := fetched(record(t, 0, 1, tick("A")))
	fetches[0].Topics[0].Partitions = append(fetches[0].Topics[0].Partitions, kgo.FetchPartition{Partition: 7, Err: brokerGone})
	l := newLoop(t, nil,
		returning(fetches),
		returning(fetched(record(t, 0, 2, tick("A")))),
	)

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil: a failed fetch is retried by the next poll, it does not stop the engine", err)
	}

	// Partition 7 gave no record, so no offset is committed for it.
	l.wantJournal(t,
		"handle ticks A@1",
		"finish",
		"commit records [1] next 0:2",
		"handle ticks A@2",
		"finish",
		"commit records [2] next 0:3",
	)
	logs := l.logs.String()
	if !strings.Contains(logs, "fetch failed") || !strings.Contains(logs, "partition=7") || !strings.Contains(logs, brokerGone.Error()) {
		t.Fatalf("the failed fetch of partition 7 is not in the log:\n%s", logs)
	}
}

func TestWithoutHistoryNoWarmRequestIsTaken(t *testing.T) {
	l := newLoop(t, nil, returning(fetched(record(t, 0, 1, tick("A")))))
	l.evaluator.warm = []engine.WarmRequest{{Symbol: "A", Interval: "1min"}}

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil after a clean stop", err)
	}

	if l.evaluator.warmTaken != 0 || len(l.evaluator.applied) != 0 {
		t.Fatalf("warm requests taken %d times and %d histories applied by a consumer that has no history source",
			l.evaluator.warmTaken, len(l.evaluator.applied))
	}
}

// countingHistory serves numbered candles and signals every fetch.
type countingHistory struct {
	mu      sync.Mutex
	asked   []engine.WarmRequest
	fetched chan struct{}
}

func newCountingHistory() *countingHistory {
	return &countingHistory{fetched: make(chan struct{}, 16)}
}

// fetch answers the n-th call with one candle closing at n.
func (h *countingHistory) fetch(_ context.Context, req engine.WarmRequest) ([]engine.Candle, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.asked = append(h.asked, req)
	h.fetched <- struct{}{}
	return []engine.Candle{{Close: float64(len(h.asked))}}, nil
}

func (h *countingHistory) requests() []engine.WarmRequest {
	h.mu.Lock()
	defer h.mu.Unlock()
	return slices.Clone(h.asked)
}

// idleUntilApplied makes the loop poll an idle topic until the evaluator
// has applied want histories, then stops it. A poll waits for the next
// history to be fetched, as a real poll waits for records, and returns
// empty-handed so that the loop can apply it.
func (l *loop) idleUntilApplied(history *countingHistory, want int) {
	seen := 0
	l.fetcher.idle = func(ctx context.Context) kgo.Fetches {
		applied := len(l.evaluator.applied)
		if applied >= want {
			return l.fetcher.stopped()
		}
		if seen <= applied {
			select {
			case <-history.fetched:
				seen++
			case <-ctx.Done():
			}
		}
		// The warmer hands the fetched history over on its own goroutine.
		runtime.Gosched()
		return kgo.NewErrFetch(context.DeadlineExceeded)
	}
}

func TestRequestedHistoryIsLoadedOffTheLoopAndAppliedBetweenPolls(t *testing.T) {
	req := engine.WarmRequest{Symbol: "BTC/USD", Interval: "5min"}
	history := newCountingHistory()
	l := newLoop(t, history.fetch, returning(fetched(record(t, 0, 1, ruleAdded("BTC/USD")))))
	l.evaluator.warm = []engine.WarmRequest{req}
	l.idleUntilApplied(history, 1)

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil after a clean stop", err)
	}

	if asked := history.requests(); len(asked) != 1 || asked[0] != req {
		t.Fatalf("history asked for %+v, want once for %+v", asked, req)
	}
	applied := l.evaluator.applied
	if len(applied) != 1 || applied[0].req != req || len(applied[0].candles) != 1 || applied[0].candles[0].Close != 1 {
		t.Fatalf("applied %+v, want the one loaded candle for %+v, once", applied, req)
	}
	if !strings.Contains(l.logs.String(), "indicator history loaded") {
		t.Fatalf("loading the history is not in the log:\n%s", l.logs)
	}
}

func TestHistoryThatLagsTheMarketIsFetchedAgain(t *testing.T) {
	req := engine.WarmRequest{Symbol: "BTC/USD", Interval: "5min"}
	history := newCountingHistory()
	l := newLoop(t, history.fetch, returning(fetched(record(t, 0, 1, ruleAdded("BTC/USD")))))
	l.consumer.warmer.catchUp = 0
	l.evaluator.warm = []engine.WarmRequest{req}
	// The first history does not reach the last closed candle; the second
	// does.
	l.evaluator.again = []bool{true, false}
	l.idleUntilApplied(history, 2)

	if err := l.run(t); err != nil {
		t.Fatalf("Run = %v, want nil after a clean stop", err)
	}

	if asked := history.requests(); len(asked) != 2 || asked[0] != req || asked[1] != req {
		t.Fatalf("history asked for %+v, want twice for %+v", asked, req)
	}
	applied := l.evaluator.applied
	if len(applied) != 2 {
		t.Fatalf("%d histories applied, want 2: the lagging one and the one fetched again", len(applied))
	}
	for i, result := range applied {
		if result.req != req || len(result.candles) != 1 || result.candles[0].Close != float64(i+1) {
			t.Fatalf("history %d applied as %+v, want fetch %d for %+v", i+1, result, i+1, req)
		}
	}
	if !strings.Contains(l.logs.String(), "fetching again") {
		t.Fatalf("fetching the history again is not in the log:\n%s", l.logs)
	}
}

// An engine that says nothing cannot be told from one that is stuck, so the
// loop reports what it did, and reports even when it did nothing.
func TestTheLoopReportsItsProgress(t *testing.T) {
	l := newLoop(t, nil,
		returning(fetched(record(t, 0, 5, ruleAdded("BTC/USD")), record(t, 0, 6, tick("BTC/USD")), record(t, 0, 7, tick("BTC/USD")))),
		returning(kgo.Fetches{}),
	)
	l.consumer.reportEvery = 0 // report after every poll

	if err := l.run(t); err != nil {
		t.Fatal(err)
	}
	logs := l.logs.String()
	if !strings.Contains(logs, `msg="engine progress"`) || !strings.Contains(logs, "records=3 ticks=2 rule_changes=1") {
		t.Fatalf("no report of 3 records, 2 ticks and 1 rule change in:\n%s", logs)
	}
	// The poll that brought nothing is reported too, with zeros.
	if !strings.Contains(logs, "records=0 ticks=0 rule_changes=0") {
		t.Fatalf("the idle poll was not reported in:\n%s", logs)
	}
}
