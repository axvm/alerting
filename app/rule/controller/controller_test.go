package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"alertengine/app/event"
	"alertengine/app/platform/httpserver"
	"alertengine/app/rule"
	"alertengine/app/rule/service"
)

const (
	streamCondition = `{"left": {"price": {}}, "op": "gt", "right": {"value": 1}}`
	streamRule      = `{"name": "above one", "symbols": ["eur/usd", "EVAL:A"], "condition": ` + streamCondition + `}`
)

// memoryStore keeps rules in creation order, the way the real store lists
// them.
type memoryStore struct {
	rules []rule.Rule
	err   error
}

func (m *memoryStore) Create(_ context.Context, rl rule.Rule) error {
	if m.err != nil {
		return m.err
	}
	m.rules = append(m.rules, rl)
	return nil
}

func (m *memoryStore) List(_ context.Context, userID string) ([]rule.Rule, error) {
	if m.err != nil {
		return nil, m.err
	}
	var out []rule.Rule
	for _, rl := range m.rules {
		if rl.UserID == userID {
			out = append(out, rl)
		}
	}
	return out, nil
}

func (m *memoryStore) Delete(_ context.Context, userID, ruleID string) ([]string, bool, error) {
	if m.err != nil {
		return nil, false, m.err
	}
	for i, rl := range m.rules {
		if rl.ID == ruleID && rl.UserID == userID {
			m.rules = append(m.rules[:i], m.rules[i+1:]...)
			return rl.Symbols, true, nil
		}
	}
	return nil, false, nil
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

// api is the rules controller on the API's router, over the real service
// with a store and a publisher in memory.
type api struct {
	router    http.Handler
	store     *memoryStore
	publisher *recordingPublisher
}

func newAPI() *api {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	a := &api{store: &memoryStore{}, publisher: &recordingPublisher{}}
	router := httpserver.NewRouter(log)
	New(service.New(a.store, a.publisher, log)).Register(router)
	a.router = router
	return a
}

func (a *api) do(method, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	rec := httptest.NewRecorder()
	a.router.ServeHTTP(rec, req)
	return rec
}

// create posts a valid rule for the user and returns its id.
func (a *api) create(t *testing.T, userID, body string) string {
	t.Helper()
	rec := a.do(http.MethodPost, "/users/"+userID+"/rules", body)
	if rec.Code != http.StatusCreated {
		t.Fatalf("POST rules for %s: status %d, body %s, want 201", userID, rec.Code, rec.Body)
	}
	var id string
	if err := json.Unmarshal(fields(t, rec, "rule_id")["rule_id"], &id); err != nil || id == "" {
		t.Fatalf("POST rules for %s: body %s, want a non-empty string rule_id", userID, rec.Body)
	}
	return id
}

// fields decodes a JSON object response and fails unless it has exactly the
// wanted keys.
func fields(t *testing.T, rec *httptest.ResponseRecorder, keys ...string) map[string]json.RawMessage {
	t.Helper()
	if got := rec.Header().Get("Content-Type"); !strings.HasPrefix(got, "application/json") {
		t.Fatalf("Content-Type %q, want application/json; body %s", got, rec.Body)
	}
	var out map[string]json.RawMessage
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("body %q is not a JSON object: %v", rec.Body, err)
	}
	if len(out) != len(keys) {
		t.Fatalf("body %s, want an object with exactly the keys %v", rec.Body, keys)
	}
	for _, key := range keys {
		if _, ok := out[key]; !ok {
			t.Fatalf("body %s has no %q, want exactly the keys %v", rec.Body, key, keys)
		}
	}
	return out
}

// errorReason returns the reason of an {"error": "..."} response.
func errorReason(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var reason string
	if err := json.Unmarshal(fields(t, rec, "error")["error"], &reason); err != nil {
		t.Fatalf("error in %s is not a string: %v", rec.Body, err)
	}
	if reason == "" {
		t.Fatalf("body %s: the error must say what is wrong", rec.Body)
	}
	return reason
}

func TestCreateAnswers201WithTheNewRulesID(t *testing.T) {
	a := newAPI()

	rec := a.do(http.MethodPost, "/users/u1/rules", streamRule)

	if rec.Code != http.StatusCreated {
		t.Fatalf("status %d, body %s, want 201", rec.Code, rec.Body)
	}
	var id string
	if err := json.Unmarshal(fields(t, rec, "rule_id")["rule_id"], &id); err != nil || id == "" {
		t.Fatalf("body %s, want a non-empty string rule_id", rec.Body)
	}
	if len(a.store.rules) != 1 {
		t.Fatalf("%d rules stored, want 1", len(a.store.rules))
	}
	stored := a.store.rules[0]
	if stored.ID != id || stored.UserID != "u1" || stored.Name != "above one" || strings.Join(stored.Symbols, ",") != "EUR/USD,EVAL:A" {
		t.Fatalf("stored %+v, want rule %s of user u1 named \"above one\" on EUR/USD and EVAL:A", stored, id)
	}
	if len(a.publisher.published) != 2 || a.publisher.published[0].Rule.UserID != "u1" || a.publisher.published[0].Rule.RuleID != id {
		t.Fatalf("published %+v, want the rule announced to the engine once per symbol for user u1", a.publisher.published)
	}
}

func TestCreateAnswers400WithTheReasonForARuleTheCallerMustFix(t *testing.T) {
	cases := []struct {
		name, body, reason string
	}{
		{"empty body", ``, "body is not valid JSON"},
		{"broken JSON", `{"name": `, "body is not valid JSON"},
		{"not an object", `null`, "body must be a JSON object"},
		{"no symbols", `{"name": "n", "condition": ` + streamCondition + `}`, "symbols: required"},
		{"no condition", `{"name": "n", "symbols": ["A"]}`, "condition: required"},
		{"unknown operator", `{"symbols": ["A"], "condition": {"left": {"price": {}}, "op": "above", "right": {"value": 1}}}`, "condition.op"},
		{
			"unsupported interval",
			`{"symbols": ["A"], "condition": {"left": {"indicator": {"name": "rsi", "interval": "2min", "time_period": 14}}, "op": "lt", "right": {"value": 30}}}`,
			`condition.left.indicator.interval: unsupported interval "2min"`,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			a := newAPI()

			rec := a.do(http.MethodPost, "/users/u1/rules", tc.body)

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status %d, body %s, want 400", rec.Code, rec.Body)
			}
			if reason := errorReason(t, rec); !strings.Contains(reason, tc.reason) {
				t.Fatalf("error %q, want it to contain %q", reason, tc.reason)
			}
			if len(a.store.rules) != 0 || len(a.publisher.published) != 0 {
				t.Fatalf("a rejected rule was stored or announced: %+v, %+v", a.store.rules, a.publisher.published)
			}
		})
	}
}

func TestAnErrorReasonIsNotEscapedForHTML(t *testing.T) {
	a := newAPI()

	rec := a.do(http.MethodPost, "/users/u1/rules", `{"symbols": ["A"], "condition": {"left": {"price": {}}, "op": "<gt>", "right": {"value": 1}}}`)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d, body %s, want 400", rec.Code, rec.Body)
	}
	if !strings.Contains(rec.Body.String(), "<gt>") {
		t.Fatalf("body %s, want the operator quoted as it was sent, <gt>, not as \\u003cgt\\u003e", rec.Body)
	}
}

func TestCreateAnswers500WithoutTheCauseWhenTheRuleCannotBeKept(t *testing.T) {
	cases := map[string]func(*api){
		"the store fails":     func(a *api) { a.store.err = errors.New("pg: connection refused") },
		"the publisher fails": func(a *api) { a.publisher.err = errors.New("kafka: broker down") },
	}
	for name, breakIt := range cases {
		t.Run(name, func(t *testing.T) {
			a := newAPI()
			breakIt(a)

			rec := a.do(http.MethodPost, "/users/u1/rules", streamRule)

			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status %d, body %s, want 500", rec.Code, rec.Body)
			}
			if reason := errorReason(t, rec); reason != "internal error" {
				t.Fatalf("error %q, want \"internal error\" and nothing about the cause", reason)
			}
			if len(a.store.rules) != 0 {
				t.Fatalf("a rule that answered 500 was kept: %+v", a.store.rules)
			}
		})
	}
}

func TestCreateAnswers413ForABodyOverTheLimit(t *testing.T) {
	a := newAPI()

	rec := a.do(http.MethodPost, "/users/u1/rules", `{"name": "`+strings.Repeat("n", maxBodyBytes)+`"}`)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, want 413 for a body over %d bytes", rec.Code, maxBodyBytes)
	}
	errorReason(t, rec)
	if len(a.store.rules) != 0 {
		t.Fatalf("an oversized rule was stored: %d rules", len(a.store.rules))
	}
}

func TestListAnswersTheUsersRulesInCreationOrder(t *testing.T) {
	a := newAPI()
	first := a.create(t, "u1", streamRule)
	a.create(t, "u2", `{"name": "someone else's", "symbols": ["BTC/USD"], "condition": `+streamCondition+`}`)
	second := a.create(t, "u1", `{"symbols": ["AAPL"], "condition": {"left": {"price": {}}, "op": "crosses_below", "right": {"indicator": {"name": "sma", "interval": "1day", "time_period": 20}}}}`)

	rec := a.do(http.MethodGet, "/users/u1/rules", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	var rules []map[string]json.RawMessage
	if err := json.Unmarshal(fields(t, rec, "rules")["rules"], &rules); err != nil {
		t.Fatalf("rules in %s is not an array of objects: %v", rec.Body, err)
	}
	if len(rules) != 2 {
		t.Fatalf("%d rules in %s, want the 2 rules of u1 and not the rule of u2", len(rules), rec.Body)
	}
	want := []map[string]string{
		{"rule_id": `"` + first + `"`, "name": `"above one"`, "symbols": `["EUR/USD","EVAL:A"]`, "condition": `{"left":{"price":{}},"op":"gt","right":{"value":1}}`},
		{"rule_id": `"` + second + `"`, "name": `""`, "symbols": `["AAPL"]`, "condition": `{"left":{"price":{}},"op":"crosses_below","right":{"indicator":{"name":"sma","interval":"1day","time_period":20}}}`},
	}
	for i, rl := range rules {
		if len(rl) != len(want[i]) {
			t.Errorf("rule %d has the keys of %v, want exactly rule_id, name, symbols and condition", i, rl)
		}
		for key, value := range want[i] {
			if string(rl[key]) != value {
				t.Errorf("rule %d: %s = %s, want %s", i, key, rl[key], value)
			}
		}
	}
}

func TestListAnswersAnEmptyArrayForAUserWithoutRules(t *testing.T) {
	a := newAPI()
	a.create(t, "u2", streamRule)

	rec := a.do(http.MethodGet, "/users/u1/rules", "")

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	if got := string(fields(t, rec, "rules")["rules"]); got != "[]" {
		t.Fatalf("rules = %s, want [] and not null", got)
	}
}

func TestListAnswers500WithoutTheCauseWhenTheStoreFails(t *testing.T) {
	a := newAPI()
	a.store.err = errors.New("pg: connection refused")

	rec := a.do(http.MethodGet, "/users/u1/rules", "")

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status %d, body %s, want 500", rec.Code, rec.Body)
	}
	if reason := errorReason(t, rec); reason != "internal error" {
		t.Fatalf("error %q, want \"internal error\" and nothing about the cause", reason)
	}
}

func TestDeleteAnswers204WithoutABodyAndTellsTheEngine(t *testing.T) {
	a := newAPI()
	id := a.create(t, "u1", streamRule)
	a.publisher.published = nil

	rec := a.do(http.MethodDelete, "/users/u1/rules/"+id, "")

	if rec.Code != http.StatusNoContent || rec.Body.Len() != 0 {
		t.Fatalf("status %d, body %q, want 204 and no body", rec.Code, rec.Body)
	}
	if len(a.store.rules) != 0 {
		t.Fatalf("the rule is still stored: %+v", a.store.rules)
	}
	if len(a.publisher.published) != 2 || a.publisher.published[0].Type != event.TypeRuleRemoved || a.publisher.published[0].Rule.RuleID != id {
		t.Fatalf("published %+v, want rule_removed for %s on each of its 2 symbols", a.publisher.published, id)
	}
}

func TestDeleteAnswers404ForARuleTheUserDoesNotHave(t *testing.T) {
	a := newAPI()
	id := a.create(t, "u1", streamRule)

	cases := map[string]string{
		"a rule that never existed": "/users/u1/rules/r_missing",
		"another user's rule":       "/users/u2/rules/" + id,
	}
	for name, path := range cases {
		t.Run(name, func(t *testing.T) {
			rec := a.do(http.MethodDelete, path, "")

			if rec.Code != http.StatusNotFound {
				t.Fatalf("status %d, body %s, want 404", rec.Code, rec.Body)
			}
			ruleID := path[strings.LastIndex(path, "/")+1:]
			if reason := errorReason(t, rec); !strings.Contains(reason, ruleID) {
				t.Fatalf("error %q, want it to name the rule %s", reason, ruleID)
			}
			if len(a.store.rules) != 1 {
				t.Fatalf("the rule of u1 was deleted through %s", path)
			}
		})
	}
}

func TestDeleteAnswers500WithoutTheCauseWhenTheStoreFails(t *testing.T) {
	a := newAPI()
	a.store.err = errors.New("pg: connection refused")

	rec := a.do(http.MethodDelete, "/users/u1/rules/r_1", "")

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status %d, body %s, want 500", rec.Code, rec.Body)
	}
	if reason := errorReason(t, rec); reason != "internal error" {
		t.Fatalf("error %q, want \"internal error\" and nothing about the cause", reason)
	}
}

// symbolCheck answers every symbol check the same way.
type symbolCheck struct {
	spelled string
	err     error
}

func (c symbolCheck) Canonical(context.Context, string) (string, error) { return c.spelled, c.err }

func newAPIChecking(check symbolCheck) *api {
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	a := &api{store: &memoryStore{}, publisher: &recordingPublisher{}}
	router := httpserver.NewRouter(log)
	New(service.New(a.store, a.publisher, log).CheckSymbols(check)).Register(router)
	a.router = router
	return a
}

const ruleOnBinance = `{"name":"n","symbols":["BTC/USD:BINANCE"],"condition":{"left":{"price":{}},"op":"gt","right":{"value":1}}}`

func TestASymbolWithAnExchangeIsListedAsTheMarketSpellsIt(t *testing.T) {
	a := newAPIChecking(symbolCheck{spelled: "BTC/USD:Binance"})
	if rec := a.do(http.MethodPost, "/users/u1/rules", ruleOnBinance); rec.Code != http.StatusCreated {
		t.Fatalf("create = %d %s", rec.Code, rec.Body)
	}
	if body := a.do(http.MethodGet, "/users/u1/rules", "").Body.String(); !strings.Contains(body, `"symbols":["BTC/USD:Binance"]`) {
		t.Fatalf("the rule is listed as %s, want the market's spelling of the symbol", body)
	}
}

func TestASymbolTheMarketDoesNotHaveIs400(t *testing.T) {
	a := newAPIChecking(symbolCheck{err: service.ErrUnknownSymbol})
	rec := a.do(http.MethodPost, "/users/u1/rules", ruleOnBinance)
	if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "BTC/USD:BINANCE") {
		t.Fatalf("got %d %s, want 400 naming the symbol", rec.Code, rec.Body)
	}
}

func TestASymbolThatCannotBeCheckedRightNowIs503(t *testing.T) {
	a := newAPIChecking(symbolCheck{err: errors.New("dial tcp: i/o timeout")})
	rec := a.do(http.MethodPost, "/users/u1/rules", ruleOnBinance)
	if rec.Code != http.StatusServiceUnavailable || strings.Contains(rec.Body.String(), "dial tcp") {
		t.Fatalf("got %d %s, want 503 without the cause", rec.Code, rec.Body)
	}
	if len(a.publisher.published) != 0 {
		t.Fatal("a rule that was not created was announced to the engine")
	}
}
