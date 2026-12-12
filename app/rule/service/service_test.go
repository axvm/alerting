package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"slices"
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

// market is a symbol check that knows a fixed set of spellings.
type market struct {
	known map[string]string
	err   error
	asked []string
}

func (m *market) Canonical(_ context.Context, symbol string) (string, error) {
	m.asked = append(m.asked, symbol)
	if m.err != nil {
		return "", m.err
	}
	if spelled, ok := m.known[symbol]; ok {
		return spelled, nil
	}
	return "", ErrUnknownSymbol
}

func createWith(t *testing.T, m *market, symbols string) (rule.Rule, *recordingPublisher, error) {
	t.Helper()
	publisher := &recordingPublisher{}
	svc, _ := newService(publisher)
	svc.CheckSymbols(m)
	rl, err := svc.Create(context.Background(), "u1", []byte(`{"symbols": `+symbols+`, "condition": `+validCondition+`}`))
	return rl, publisher, err
}

// The price stream knows "BTC/USD:Binance" and refuses "BTC/USD:BINANCE".
// A rule stored the second way would never get a tick, so the rule is
// stored, and announced to the engine, the way the market spells it.
func TestASymbolWithAnExchangeIsStoredAsTheMarketSpellsIt(t *testing.T) {
	m := &market{known: map[string]string{"BTC/USD:BINANCE": "BTC/USD:Binance", "BTC/USD:COINBASE PRO": "BTC/USD:Coinbase Pro"}}
	rl, publisher, err := createWith(t, m, `["btc/usd:binance", "BTC/USD:Coinbase Pro", "ETH/USD"]`)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"BTC/USD:Binance", "BTC/USD:Coinbase Pro", "ETH/USD"}
	if !slices.Equal(rl.Symbols, want) {
		t.Fatalf("stored symbols %v, want %v", rl.Symbols, want)
	}
	for i, symbol := range want {
		if got := publisher.published[i].Rule.Symbol; got != symbol {
			t.Errorf("the engine was told about %q, want %q", got, symbol)
		}
	}
	// Symbols without an exchange cost no lookup.
	if !slices.Equal(m.asked, []string{"BTC/USD:BINANCE", "BTC/USD:COINBASE PRO"}) {
		t.Fatalf("the market was asked about %v", m.asked)
	}
}

func TestASymbolOnAnExchangeTheMarketDoesNotHaveIsRefused(t *testing.T) {
	_, publisher, err := createWith(t, &market{}, `["BTC/USD:Kraken"]`)
	var invalid *ValidationError
	if !errors.As(err, &invalid) || !strings.Contains(invalid.Reason, "symbols[0]") || !strings.Contains(invalid.Reason, "BTC/USD:KRAKEN") {
		t.Fatalf("err = %v, want a validation error naming symbols[0] and the symbol", err)
	}
	if len(publisher.published) != 0 {
		t.Fatal("a refused rule was announced to the engine")
	}
}

func TestEvalSymbolsAreNeverCheckedWithTheMarket(t *testing.T) {
	m := &market{}
	rl, _, err := createWith(t, m, `["EVAL:A", "EVAL:B:C"]`)
	if err != nil || len(m.asked) != 0 || !slices.Equal(rl.Symbols, []string{"EVAL:A", "EVAL:B:C"}) {
		t.Fatalf("symbols %v, market asked about %v, err %v", rl.Symbols, m.asked, err)
	}
}

func TestTwoSpellingsOfOneSymbolAreOneSymbol(t *testing.T) {
	m := &market{known: map[string]string{"AAPL:NASDAQ": "AAPL:NASDAQ", "AAPL:XNGS": "AAPL:NASDAQ"}}
	rl, publisher, err := createWith(t, m, `["AAPL:NASDAQ", "AAPL:XNGS"]`)
	if err != nil || !slices.Equal(rl.Symbols, []string{"AAPL:NASDAQ"}) || len(publisher.published) != 1 {
		t.Fatalf("symbols %v, %d announcements, err %v; want one symbol announced once", rl.Symbols, len(publisher.published), err)
	}
}

// Without a market to ask (no API key), the rule is kept as it was given
// rather than refused.
func TestWithoutAMarketToAskTheSymbolIsKeptAsGiven(t *testing.T) {
	rl, _, err := createWith(t, &market{err: ErrSymbolsUnchecked}, `["BTC/USD:Binance"]`)
	if err != nil || !slices.Equal(rl.Symbols, []string{"BTC/USD:BINANCE"}) {
		t.Fatalf("symbols %v, err %v", rl.Symbols, err)
	}
}

// When the market cannot be reached the rule is not stored: its symbol may
// be one the stream would refuse.
func TestWhenTheMarketCannotAnswerTheRuleIsNotCreated(t *testing.T) {
	publisher := &recordingPublisher{}
	svc, store := newService(publisher)
	svc.CheckSymbols(&market{err: errors.New("timeout")})
	_, err := svc.Create(context.Background(), "u1", []byte(`{"symbols": ["BTC/USD:Binance"], "condition": `+validCondition+`}`))
	var invalid *ValidationError
	if !errors.Is(err, ErrSymbolCheckFailed) || errors.As(err, &invalid) {
		t.Fatalf("err = %v, want ErrSymbolCheckFailed and not a validation error", err)
	}
	if len(store.rules) != 0 || len(publisher.published) != 0 {
		t.Fatal("the rule was stored or announced although its symbol was not checked")
	}
}
