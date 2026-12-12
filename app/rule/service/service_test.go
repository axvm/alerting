package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"strings"
	"testing"

	"alertengine/app/event"
	"alertengine/app/rule"
)

const validCondition = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`

func TestParseRejects(t *testing.T) {
	cases := []struct {
		name, body, reason string
	}{
		{"broken JSON", `{"name": `, "body is not valid JSON"},
		{"not an object", `null`, "body must be a JSON object"},
		{"no symbols", `{"condition": ` + validCondition + `}`, "symbols: required"},
		{"empty symbols", `{"symbols": [], "condition": ` + validCondition + `}`, "symbols: required"},
		{"blank symbol", `{"symbols": ["EUR/USD", " "], "condition": ` + validCondition + `}`, "symbols[1]: must not be empty"},
		{"numeric symbol", `{"symbols": [7], "condition": ` + validCondition + `}`, "symbols[0]: must be a string"},
		{"numeric name", `{"name": 5, "symbols": ["A"], "condition": ` + validCondition + `}`, "name: must be a string"},
		{"no condition", `{"symbols": ["A"]}`, "condition: required"},
		{"bad condition", `{"symbols": ["A"], "condition": {"left": {"price": {}}, "op": "gt"}}`, "condition.right: required"},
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

func TestParseNormalisesSymbols(t *testing.T) {
	rl, err := Parse([]byte(`{"name": "n", "symbols": [" eur/usd ", "EUR/USD", "EVAL:A"], "condition": ` + validCondition + `}`))
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(rl.Symbols, ","); got != "EUR/USD,EVAL:A" {
		t.Fatalf("symbols = %s", got)
	}
	if string(rl.Condition) != `{"left":{"price":{}},"op":"gt","right":{"value":1}}` {
		t.Fatalf("condition = %s", rl.Condition)
	}
}

type memoryStore struct {
	rules map[string]rule.Rule
}

func (m *memoryStore) Create(_ context.Context, rl rule.Rule) error {
	m.rules[rl.ID] = rl
	return nil
}

func (m *memoryStore) List(_ context.Context, userID string) ([]rule.Rule, error) {
	var out []rule.Rule
	for _, rl := range m.rules {
		if rl.UserID == userID {
			out = append(out, rl)
		}
	}
	return out, nil
}

func (m *memoryStore) Delete(_ context.Context, userID, ruleID string) ([]string, bool, error) {
	rl, ok := m.rules[ruleID]
	if !ok || rl.UserID != userID {
		return nil, false, nil
	}
	delete(m.rules, ruleID)
	return rl.Symbols, true, nil
}

type recordingPublisher struct {
	published []event.Envelope
	err       error
}

func (p *recordingPublisher) Publish(_ context.Context, envelopes ...event.Envelope) error {
	if p.err != nil {
		return p.err
	}
	p.published = append(p.published, envelopes...)
	return nil
}

func newService(publisher *recordingPublisher) (*Service, *memoryStore) {
	store := &memoryStore{rules: make(map[string]rule.Rule)}
	return New(store, publisher, slog.New(slog.NewTextHandler(io.Discard, nil))), store
}

func TestCreateAnnouncesEachSymbol(t *testing.T) {
	publisher := &recordingPublisher{}
	svc, store := newService(publisher)

	rl, err := svc.Create(context.Background(), "u1", []byte(`{"symbols": ["A", "B"], "condition": `+validCondition+`}`))
	if err != nil {
		t.Fatal(err)
	}
	if _, stored := store.rules[rl.ID]; !stored || rl.UserID != "u1" {
		t.Fatalf("rule not stored for the user: %+v", rl)
	}
	if len(publisher.published) != 2 {
		t.Fatalf("published %d messages, want 2", len(publisher.published))
	}
	for i, symbol := range []string{"A", "B"} {
		got := publisher.published[i]
		if got.Type != event.TypeRuleAdded || got.Rule.Symbol != symbol || got.Rule.RuleID != rl.ID || got.Rule.UserID != "u1" {
			t.Errorf("message %d = %+v %+v", i, got, got.Rule)
		}
	}
}

func TestCreateDoesNotKeepARuleTheEngineNeverHeardOf(t *testing.T) {
	svc, store := newService(&recordingPublisher{err: errors.New("broker down")})

	if _, err := svc.Create(context.Background(), "u1", []byte(`{"symbols": ["A"], "condition": `+validCondition+`}`)); err == nil {
		t.Fatal("want an error")
	}
	if len(store.rules) != 0 {
		t.Fatalf("rule kept although it was not announced: %v", store.rules)
	}
}

func TestDeleteIsScopedToTheUser(t *testing.T) {
	publisher := &recordingPublisher{}
	svc, _ := newService(publisher)
	rl, err := svc.Create(context.Background(), "u1", []byte(`{"symbols": ["A"], "condition": `+validCondition+`}`))
	if err != nil {
		t.Fatal(err)
	}

	if err := svc.Delete(context.Background(), "u2", rl.ID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("another user's delete: got %v, want ErrNotFound", err)
	}
	if err := svc.Delete(context.Background(), "u1", rl.ID); err != nil {
		t.Fatal(err)
	}
	last := publisher.published[len(publisher.published)-1]
	if last.Type != event.TypeRuleRemoved || last.Rule.RuleID != rl.ID || last.Rule.Symbol != "A" {
		t.Fatalf("last message = %+v %+v", last, last.Rule)
	}
}

func TestDailyRuleIsStoredButNotAnnouncedToTheTickEngine(t *testing.T) {
	publisher := &recordingPublisher{}
	svc, _ := newService(publisher)
	body := `{"name":"daily","symbols":["AAPL"],"condition":{"left":{"indicator":{"name":"rsi","interval":"1day","time_period":14}},"op":"lt","right":{"value":30}}}`
	rl, err := svc.Create(context.Background(), "u1", []byte(body))
	if err != nil {
		t.Fatal(err)
	}
	if rl.Stream || len(publisher.published) != 0 {
		t.Fatalf("stream = %v, published %d; a daily rule belongs to the daily worker alone", rl.Stream, len(publisher.published))
	}
	if rules, _ := svc.List(context.Background(), "u1"); len(rules) != 1 {
		t.Fatalf("stored %d rules, want 1", len(rules))
	}
}
