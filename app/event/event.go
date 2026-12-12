// Package event defines the messages on the events topic. Ticks and rule
// changes for one symbol share a partition, so the engine sees them in the
// order they were published.
package event

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

// Message types.
const (
	TypeTicks       = "ticks"
	TypeRuleAdded   = "rule_added"
	TypeRuleRemoved = "rule_removed"
)

// EvalPrefix marks symbols that exist only for the eval ticks endpoint.
const EvalPrefix = "EVAL:"

// MaxTicksPerMessage bounds a tick batch. The engine numbers the ticks of a
// message within this range to order every state change.
const MaxTicksPerMessage = 1_000_000

// Envelope is one message on the topic.
type Envelope struct {
	Type string `json:"type"`
	// BatchID is set for an eval ticks request: the engine applies the batch
	// all or nothing and records the outcome under this id.
	BatchID string `json:"batch_id,omitempty"`
	Ticks   []Tick `json:"ticks,omitempty"`
	Rule    *Rule  `json:"rule,omitempty"`
}

// Tick is one price observation.
type Tick struct {
	Symbol    string    `json:"symbol"`
	Price     float64   `json:"price"`
	Timestamp time.Time `json:"timestamp"`
}

// Rule is a rule attached to, or detached from, one symbol.
type Rule struct {
	RuleID    string          `json:"rule_id"`
	UserID    string          `json:"user_id,omitempty"`
	Symbol    string          `json:"symbol"`
	Condition json.RawMessage `json:"condition,omitempty"`
}

// PartitionKey is the record key for a symbol. Every EVAL: symbol shares one
// key, and so one partition, which lets a request touching several of them
// be applied atomically.
func PartitionKey(symbol string) string {
	if strings.HasPrefix(symbol, EvalPrefix) {
		return EvalPrefix
	}
	return symbol
}

func (e Envelope) key() (string, error) {
	switch {
	case e.Rule != nil:
		return PartitionKey(e.Rule.Symbol), nil
	case len(e.Ticks) > 0:
		return PartitionKey(e.Ticks[0].Symbol), nil
	}
	return "", fmt.Errorf("event: %s message has neither a rule nor ticks", e.Type)
}

// Decode parses a record value.
func Decode(value []byte) (Envelope, error) {
	var e Envelope
	if err := json.Unmarshal(value, &e); err != nil {
		return Envelope{}, fmt.Errorf("event: decode: %w", err)
	}
	switch e.Type {
	case TypeTicks:
	case TypeRuleAdded, TypeRuleRemoved:
		if e.Rule == nil {
			return Envelope{}, fmt.Errorf("event: %s message without a rule", e.Type)
		}
	default:
		return Envelope{}, fmt.Errorf("event: unknown message type %q", e.Type)
	}
	return e, nil
}

// Publisher writes envelopes to the topic.
type Publisher struct {
	client *kgo.Client
	// rules, when set, is a topic that gets a copy of every rule change.
	rules string
}

// NewPublisher returns a publisher that produces through client.
func NewPublisher(client *kgo.Client) *Publisher {
	return &Publisher{client: client}
}

// MirrorRuleChanges makes the publisher also write every rule change to
// topic. The events feed mixes rule changes with ticks, which the engine
// needs for their order; a reader that only follows rules, such as the
// stream ingest, reads this topic and never sees a tick.
func (p *Publisher) MirrorRuleChanges(topic string) *Publisher {
	p.rules = topic
	return p
}

// Publish writes the envelopes and returns once the broker has acknowledged
// all of them.
func (p *Publisher) Publish(ctx context.Context, envelopes ...Envelope) error {
	records, err := p.records(envelopes)
	if err != nil {
		return err
	}
	if err := p.client.ProduceSync(ctx, records...).FirstErr(); err != nil {
		return fmt.Errorf("event: publish: %w", err)
	}
	return nil
}

// records encodes the envelopes for the events feed, each rule change
// followed by its copy for the rules topic. Both use the symbol's key, so a
// symbol's changes keep their order in either topic.
func (p *Publisher) records(envelopes []Envelope) ([]*kgo.Record, error) {
	records := make([]*kgo.Record, 0, len(envelopes))
	for _, e := range envelopes {
		key, err := e.key()
		if err != nil {
			return nil, err
		}
		value, err := json.Marshal(e)
		if err != nil {
			return nil, fmt.Errorf("event: encode: %w", err)
		}
		records = append(records, &kgo.Record{Key: []byte(key), Value: value})
		if e.Rule != nil && p.rules != "" {
			records = append(records, &kgo.Record{Topic: p.rules, Key: []byte(key), Value: value})
		}
	}
	return records, nil
}

// Send queues the envelope and returns at once; failed is called if the
// broker does not take it. Envelopes for one symbol are delivered in the
// order they were sent.
func (p *Publisher) Send(ctx context.Context, e Envelope, failed func(error)) {
	key, err := e.key()
	if err != nil {
		failed(err)
		return
	}
	value, err := json.Marshal(e)
	if err != nil {
		failed(fmt.Errorf("event: encode: %w", err))
		return
	}
	p.client.Produce(ctx, &kgo.Record{Key: []byte(key), Value: value}, func(_ *kgo.Record, err error) {
		if err != nil {
			failed(fmt.Errorf("event: publish: %w", err))
		}
	})
}

// FormatTime renders t the way the API reports times: RFC 3339 in UTC with
// milliseconds, or with more digits when t has them.
func FormatTime(t time.Time) string {
	t = t.UTC()
	if t.Nanosecond()%int(time.Millisecond) == 0 {
		return t.Format("2006-01-02T15:04:05.000Z")
	}
	return t.Format(time.RFC3339Nano)
}
