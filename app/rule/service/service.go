// Package service validates rules and keeps the store and the engine in step.
package service

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"alertengine/app/event"
	"alertengine/app/rule"
	"alertengine/app/rule/condition"
)

const (
	maxSymbols = 100
	maxNameLen = 200
)

// ErrNotFound means the user has no rule with the given id.
var ErrNotFound = errors.New("rule not found")

// ValidationError is a rule the caller must fix; Reason says how.
type ValidationError struct {
	Reason string
}

func (e *ValidationError) Error() string { return e.Reason }

func invalid(format string, args ...any) *ValidationError {
	return &ValidationError{Reason: fmt.Sprintf(format, args...)}
}

// Store is the persistence the service needs.
type Store interface {
	Create(ctx context.Context, rl rule.Rule) error
	List(ctx context.Context, userID string) ([]rule.Rule, error)
	Delete(ctx context.Context, userID, ruleID string) (symbols []string, found bool, err error)
}

// Publisher tells the engine about rule changes.
type Publisher interface {
	Publish(ctx context.Context, envelopes ...event.Envelope) error
}

// Symbols checks symbols that name an exchange, such as "BTC/USD:BINANCE".
// Canonical returns the symbol the way the market spells it, which the
// price stream insists on; ErrUnknownSymbol when the market has no such
// symbol on that exchange; ErrSymbolsUnchecked when it has no means to
// check, in which case the symbol is kept as given.
type Symbols interface {
	Canonical(ctx context.Context, symbol string) (string, error)
}

var (
	// ErrUnknownSymbol means the market does not know the symbol.
	ErrUnknownSymbol = errors.New("unknown symbol")
	// ErrSymbolsUnchecked means symbols cannot be checked at all here.
	ErrSymbolsUnchecked = errors.New("symbols are not checked")
	// ErrSymbolCheckFailed means the check could not be made right now.
	ErrSymbolCheckFailed = errors.New("the symbol could not be checked right now")
)

// Service creates, lists and deletes rules.
type Service struct {
	store     Store
	publisher Publisher
	symbols   Symbols
	log       *slog.Logger
}

// CheckSymbols makes the service check symbols that name an exchange.
func (s *Service) CheckSymbols(symbols Symbols) *Service {
	s.symbols = symbols
	return s
}

// New returns a rule service.
func New(store Store, publisher Publisher, log *slog.Logger) *Service {
	return &Service{store: store, publisher: publisher, log: log}
}

// Create validates body, stores the rule and announces it to the engine. It
// returns once the engine is guaranteed to see the rule before any tick
// published afterwards. A rule the caller must fix is a *ValidationError.
func (s *Service) Create(ctx context.Context, userID string, body []byte) (rule.Rule, error) {
	rl, err := Parse(body)
	if err != nil {
		return rule.Rule{}, err
	}
	if rl.Symbols, err = s.canonical(ctx, rl.Symbols); err != nil {
		return rule.Rule{}, err
	}
	rl.UserID = userID
	if rl.ID, err = newID("r_"); err != nil {
		return rule.Rule{}, err
	}

	if err := s.store.Create(ctx, rl); err != nil {
		return rule.Rule{}, err
	}

	// A daily rule is not evaluated on ticks: the daily worker finds it in
	// the store, so there is nothing to announce.
	if !rl.Stream {
		return rl, nil
	}

	added := make([]event.Envelope, 0, len(rl.Symbols))
	for _, symbol := range rl.Symbols {
		added = append(added, event.Envelope{Type: event.TypeRuleAdded, Rule: &event.Rule{
			RuleID: rl.ID, UserID: rl.UserID, Symbol: symbol, Condition: rl.Condition,
		}})
	}
	if err := s.publisher.Publish(ctx, added...); err != nil {
		// The engine may never hear of the rule, so do not keep one that
		// would silently not fire.
		if _, _, deleteErr := s.store.Delete(context.WithoutCancel(ctx), userID, rl.ID); deleteErr != nil {
			s.log.Error("rule stored but not announced, and removing it failed", "rule_id", rl.ID, "error", deleteErr)
		}
		return rule.Rule{}, err
	}
	return rl, nil
}

// canonical replaces every symbol that names an exchange with the market's
// spelling of it. The price stream tells "BTC/USD:Binance" from
// "BTC/USD:BINANCE" and knows only the first, so a rule stored with the
// second would never get a tick. Symbols without an exchange, and EVAL:
// symbols, are left alone.
func (s *Service) canonical(ctx context.Context, symbols []string) ([]string, error) {
	if s.symbols == nil {
		return symbols, nil
	}
	out := make([]string, 0, len(symbols))
	seen := make(map[string]bool, len(symbols))
	for i, symbol := range symbols {
		if strings.Contains(symbol, ":") && !strings.HasPrefix(symbol, event.EvalPrefix) {
			spelled, err := s.symbols.Canonical(ctx, symbol)
			switch {
			case errors.Is(err, ErrUnknownSymbol):
				return nil, invalid("symbols[%d]: the market has no %s; name the exchange as Twelve Data does, e.g. BTC/USD:Binance", i, symbol)
			case errors.Is(err, ErrSymbolsUnchecked):
			case err != nil:
				return nil, fmt.Errorf("%w: %s: %w", ErrSymbolCheckFailed, symbol, err)
			default:
				symbol = spelled
			}
		}
		if !seen[symbol] {
			seen[symbol] = true
			out = append(out, symbol)
		}
	}
	return out, nil
}

// List returns the user's rules.
func (s *Service) List(ctx context.Context, userID string) ([]rule.Rule, error) {
	return s.store.List(ctx, userID)
}

// Delete removes the user's rule. It returns ErrNotFound when there is none.
func (s *Service) Delete(ctx context.Context, userID, ruleID string) error {
	symbols, found, err := s.store.Delete(ctx, userID, ruleID)
	if err != nil {
		return err
	}
	if !found {
		return ErrNotFound
	}

	removed := make([]event.Envelope, 0, len(symbols))
	for _, symbol := range symbols {
		removed = append(removed, event.Envelope{Type: event.TypeRuleRemoved, Rule: &event.Rule{RuleID: ruleID, Symbol: symbol}})
	}
	if err := s.publisher.Publish(ctx, removed...); err != nil {
		// The rule's state rows are gone, so the engine cannot record a
		// firing for it; it only keeps evaluating it until it restarts.
		s.log.Error("rule deleted but the engine was not told", "rule_id", ruleID, "error", err)
	}
	return nil
}

// Parse validates a rule body and returns the rule without ids.
func Parse(body []byte) (rule.Rule, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return rule.Rule{}, invalid("body is not valid JSON: %v", err)
	}
	if fields == nil {
		return rule.Rule{}, invalid("body must be a JSON object with name, symbols and condition")
	}

	var rl rule.Rule
	if raw, ok := fields["name"]; ok {
		if err := json.Unmarshal(raw, &rl.Name); err != nil {
			return rule.Rule{}, invalid("name: must be a string")
		}
		if len(rl.Name) > maxNameLen {
			return rule.Rule{}, invalid("name: longer than %d bytes", maxNameLen)
		}
	}

	symbols, err := parseSymbols(fields["symbols"])
	if err != nil {
		return rule.Rule{}, err
	}
	rl.Symbols = symbols

	raw, ok := fields["condition"]
	if !ok {
		return rule.Rule{}, invalid("condition: required")
	}
	parsed, err := condition.Parse(raw)
	if err != nil {
		return rule.Rule{}, invalid("%s", err.Error())
	}
	rl.Stream = !parsed.Daily()
	var compact bytes.Buffer
	if err := json.Compact(&compact, raw); err != nil {
		return rule.Rule{}, invalid("condition: %v", err)
	}
	rl.Condition = compact.Bytes()
	return rl, nil
}

func parseSymbols(raw json.RawMessage) ([]string, error) {
	var list []json.RawMessage
	if raw == nil || json.Unmarshal(raw, &list) != nil || len(list) == 0 {
		return nil, invalid(`symbols: required, a non-empty array of symbols such as ["EUR/USD"]`)
	}
	if len(list) > maxSymbols {
		return nil, invalid("symbols: more than %d symbols in one rule", maxSymbols)
	}

	symbols := make([]string, 0, len(list))
	seen := make(map[string]bool, len(list))
	for i, item := range list {
		var symbol string
		if err := json.Unmarshal(item, &symbol); err != nil {
			return nil, invalid("symbols[%d]: must be a string", i)
		}
		symbol = strings.ToUpper(strings.TrimSpace(symbol))
		if symbol == "" {
			return nil, invalid("symbols[%d]: must not be empty", i)
		}
		if !seen[symbol] {
			seen[symbol] = true
			symbols = append(symbols, symbol)
		}
	}
	return symbols, nil
}

func newID(prefix string) (string, error) {
	buf := make([]byte, 10)
	if _, err := rand.Read(buf); err != nil {
		return "", fmt.Errorf("generate id: %w", err)
	}
	return prefix + hex.EncodeToString(buf), nil
}
