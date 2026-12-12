// Package worker runs the engine's consume loop.
package worker

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"alertengine/app/engine"
	"alertengine/app/event"
)

// pollWait bounds one wait for records, so that loaded indicator history is
// applied promptly even when no tick arrives.
const pollWait = 250 * time.Millisecond

// Evaluator applies messages to the engine's state and records what changed.
type Evaluator interface {
	Handle(msg event.Envelope, offset int64, fx *engine.Effects)
	Finish(fx *engine.Effects)
	TakeWarmRequests() []engine.WarmRequest
	ApplyWarmup(req engine.WarmRequest, candles []engine.Candle) (again bool)
}

// Committer durably stores a batch's effects together with its offsets.
type Committer interface {
	Commit(ctx context.Context, topic string, fx *engine.Effects, next map[int32]int64) error
}

// Fetcher waits for the next records of the events topic. *kgo.Client is
// one.
type Fetcher interface {
	PollFetches(ctx context.Context) kgo.Fetches
}

// Consumer reads the events topic, evaluates each fetched batch and commits
// its effects and offsets together.
type Consumer struct {
	client    Fetcher
	evaluator Evaluator
	committer Committer
	warmer    *warmer
	topic     string
	log       *slog.Logger

	// reportEvery is how often the loop says what it has done.
	reportEvery time.Duration
	done        progress
}

// progress counts what the loop did since its last report.
type progress struct {
	since       time.Time
	records     int
	ticks       int
	ruleChanges int
	alerts      int
	rearms      int
}

// NewConsumer returns a consumer reading from client. history loads the
// candles new indicators start from; with a nil history the evaluator must
// not raise warm requests.
func NewConsumer(client Fetcher, evaluator Evaluator, committer Committer, history History, topic string, log *slog.Logger) *Consumer {
	c := &Consumer{client: client, evaluator: evaluator, committer: committer, topic: topic, log: log, reportEvery: time.Minute}
	if history != nil {
		c.warmer = newWarmer(history, log)
	}
	return c
}

// Run consumes until ctx is cancelled. It returns an error when a commit
// fails: the in-memory state is then ahead of the store, so the process must
// restart and reload it.
func (c *Consumer) Run(ctx context.Context) error {
	c.done.since = time.Now()
	for {
		c.applyLoadedHistory(ctx)

		pollCtx, cancel := context.WithTimeout(ctx, pollWait)
		fetches := c.client.PollFetches(pollCtx)
		cancel()
		if ctx.Err() != nil || fetches.IsClientClosed() {
			return nil
		}
		fetches.EachError(func(topic string, partition int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) {
				c.log.Error("fetch failed", "topic", topic, "partition", partition, "error", err)
			}
		})

		fx := engine.NewEffects()
		next := make(map[int32]int64)
		fetches.EachRecord(func(record *kgo.Record) {
			next[record.Partition] = record.Offset + 1
			msg, err := event.Decode(record.Value)
			if err != nil {
				c.log.Warn("skipped an unreadable record", "partition", record.Partition, "offset", record.Offset, "error", err)
				return
			}
			c.done.records++
			c.done.ticks += len(msg.Ticks)
			if msg.Rule != nil {
				c.done.ruleChanges++
				c.log.Debug("rule change", "type", msg.Type, "rule_id", msg.Rule.RuleID, "symbol", msg.Rule.Symbol,
					"partition", record.Partition, "offset", record.Offset)
			}
			c.evaluator.Handle(msg, record.Offset, fx)
		})
		c.evaluator.Finish(fx)

		if c.warmer != nil {
			for _, req := range c.evaluator.TakeWarmRequests() {
				c.warmer.request(ctx, req, 0)
			}
		}

		if err := c.committer.Commit(ctx, c.topic, fx, next); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("engine: %w", err)
		}
		for _, tr := range fx.Transitions {
			if tr.Active {
				c.done.alerts++
				c.log.Debug("alert", "rule_id", tr.RuleID, "symbol", tr.Symbol, "triggered_at", tr.TriggeredAt)
			} else {
				c.done.rearms++
			}
		}
		if len(fx.Transitions) > 0 || len(fx.Results) > 0 {
			c.log.Debug("batch committed", "transitions", len(fx.Transitions), "eval_batches", len(fx.Results), "symbols", len(fx.Symbols))
		}
		c.report()
	}
}

// report says, once in a while, what the loop has done since it last said
// so. A line with zeros is still worth having: it tells an idle engine from
// a stuck one.
func (c *Consumer) report() {
	if time.Since(c.done.since) < c.reportEvery {
		return
	}
	c.log.Info("engine progress", "seconds", int(time.Since(c.done.since).Round(time.Second).Seconds()),
		"records", c.done.records, "ticks", c.done.ticks, "rule_changes", c.done.ruleChanges,
		"alerts", c.done.alerts, "rearms", c.done.rearms)
	c.done = progress{since: time.Now()}
}

func (c *Consumer) applyLoadedHistory(ctx context.Context) {
	if c.warmer == nil {
		return
	}
	for {
		select {
		case result := <-c.warmer.results:
			if c.evaluator.ApplyWarmup(result.req, result.candles) {
				c.log.Info("indicator history lags the market, fetching again", "symbol", result.req.Symbol, "interval", result.req.Interval)
				c.warmer.request(ctx, result.req, c.warmer.catchUp)
				continue
			}
			c.log.Info("indicator history loaded", "symbol", result.req.Symbol, "interval", result.req.Interval, "candles", len(result.candles))
		default:
			return
		}
	}
}
