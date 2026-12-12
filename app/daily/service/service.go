package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"alertengine/app/market"
	"alertengine/app/rule"
	"alertengine/app/rule/condition"
)

const (
	// historySize is how many daily candles one call fetches. It costs one
	// credit whatever the size, and a long history is what lets smoothed
	// indicators such as RSI and EMA settle on the API's own values.
	historySize = 500
	// symbolWorkers bounds how many symbols of one rule load at once.
	symbolWorkers = 8
)

// ErrRuleNotFound means the user has no such rule.
var ErrRuleNotFound = errors.New("rule not found")

// Rules finds a user's rule.
type Rules interface {
	Get(ctx context.Context, userID, ruleID string) (rule.Rule, bool, error)
}

// Source fetches candles from the market.
type Source interface {
	TimeSeries(ctx context.Context, symbol, interval string, size int, priority market.Priority) ([]market.Candle, error)
	Fundamentals(ctx context.Context, endpoint, symbol string, priority market.Priority) (json.RawMessage, error)
}

// Cache stores closed daily candles and fundamentals responses.
type Cache interface {
	FetchedAt(ctx context.Context, symbol string) (time.Time, bool, error)
	Candles(ctx context.Context, symbol string) ([]market.Candle, error)
	Save(ctx context.Context, symbol string, candles []market.Candle, fetchedAt time.Time) error
	Fundamentals(ctx context.Context, symbol, endpoint string) (body []byte, fetchedAt time.Time, ok bool, err error)
	SaveFundamentals(ctx context.Context, symbol, endpoint string, body []byte, fetchedAt time.Time) error
}

// Alert is one firing found by a backtest.
type Alert struct {
	Symbol string
	Date   time.Time
	Values map[string]float64
}

// Service answers questions about daily data.
type Service struct {
	rules  Rules
	source Source
	cache  Cache
	now    func() time.Time

	candleFetches      flights[[]market.Candle]
	fundamentalFetches flights[[]byte]
}

// New returns a daily service.
func New(rules Rules, source Source, cache Cache) *Service {
	return &Service{rules: rules, source: source, cache: cache, now: time.Now}
}

// Backtest returns what the rule would have fired over the last days
// trading days of each of its symbols, ordered by symbol then date.
func (s *Service) Backtest(ctx context.Context, userID, ruleID string, days int) ([]Alert, error) {
	rl, found, err := s.rules.Get(ctx, userID, ruleID)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrRuleNotFound
	}
	cond, err := condition.Parse(rl.Condition)
	if err != nil {
		return nil, fmt.Errorf("stored rule %s does not parse: %w", ruleID, err)
	}
	for _, operand := range cond.Operands() {
		if ind, ok := operand.(condition.Indicator); ok && ind.Interval != condition.DailyInterval {
			return nil, ErrNotDaily
		}
	}

	perSymbol := make([][]Alert, len(rl.Symbols))
	errs := make([]error, len(rl.Symbols))
	var wg sync.WaitGroup
	slots := make(chan struct{}, symbolWorkers)
	for i, symbol := range rl.Symbols {
		wg.Add(1)
		go func() {
			defer wg.Done()
			slots <- struct{}{}
			defer func() { <-slots }()

			candles, err := s.Candles(ctx, symbol, market.Interactive)
			if err != nil {
				errs[i] = fmt.Errorf("%s: %w", symbol, err)
				return
			}
			fields, err := s.FieldValues(ctx, cond, symbol, market.Interactive)
			if err != nil {
				errs[i] = fmt.Errorf("%s: %w", symbol, err)
				return
			}
			history, err := BuildDays(cond, candles, fields)
			if err != nil {
				errs[i] = err
				return
			}
			for _, firing := range Replay(cond, history, days) {
				perSymbol[i] = append(perSymbol[i], Alert{Symbol: symbol, Date: firing.Date, Values: firing.Values})
			}
		}()
	}
	wg.Wait()

	var alerts []Alert
	for i := range rl.Symbols {
		if errs[i] != nil {
			return nil, errs[i]
		}
		alerts = append(alerts, perSymbol[i]...)
	}
	return alerts, nil
}

// Candles returns the symbol's closed daily candles, oldest first. They are
// fetched at most once a day per symbol, whoever asks and however many ask
// at once; every other call is served from the cache.
func (s *Service) Candles(ctx context.Context, symbol string, priority market.Priority) ([]market.Candle, error) {
	today := s.now().UTC().Truncate(24 * time.Hour)
	fetchedAt, ok, err := s.cache.FetchedAt(ctx, symbol)
	if err != nil {
		return nil, err
	}
	if ok && !fetchedAt.Before(today) {
		return s.cache.Candles(ctx, symbol)
	}

	return s.candleFetches.do(ctx, symbol, func(ctx context.Context) ([]market.Candle, error) {
		return s.refresh(ctx, symbol, priority, today)
	})
}

func (s *Service) refresh(ctx context.Context, symbol string, priority market.Priority, today time.Time) ([]market.Candle, error) {
	fetched, err := s.source.TimeSeries(ctx, symbol, condition.DailyInterval, historySize, priority)
	if err != nil {
		if market.IsRequestError(err) {
			// The market does not know the symbol. Remember that for the
			// day, or every refresh would spend a credit asking again.
			if saveErr := s.cache.Save(ctx, symbol, nil, s.now()); saveErr != nil {
				return nil, saveErr
			}
		}
		return nil, err
	}
	// Only closed candles count: today's is still forming.
	closed := fetched[:0:0]
	for _, candle := range fetched {
		if candle.Start.Before(today) {
			closed = append(closed, candle)
		}
	}
	if err := s.cache.Save(ctx, symbol, closed, s.now()); err != nil {
		return nil, err
	}
	return closed, nil
}
