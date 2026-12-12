package service

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"alertengine/app/market"
	"alertengine/app/rule/condition"
)

// noData is what the cache holds when the API has nothing for a symbol at
// an endpoint. Every path into it is missing.
var noData = []byte("null")

// Fundamentals returns an endpoint's decoded response for the symbol. It is
// fetched at most once a day per symbol and endpoint; a symbol the endpoint
// has no data for yields nil.
func (s *Service) Fundamentals(ctx context.Context, symbol, endpoint string, priority market.Priority) (any, error) {
	today := s.now().UTC().Truncate(24 * time.Hour)
	body, fetchedAt, ok, err := s.cache.Fundamentals(ctx, symbol, endpoint)
	if err != nil {
		return nil, err
	}
	if !ok || fetchedAt.Before(today) {
		body, err = s.fundamentalFetches.do(ctx, endpoint+" "+symbol, func(ctx context.Context) ([]byte, error) {
			fetched, err := s.source.Fundamentals(ctx, endpoint, symbol, priority)
			switch {
			case market.IsRequestError(err):
				fetched = noData
			case err != nil:
				return nil, err
			}
			if err := s.cache.SaveFundamentals(ctx, symbol, endpoint, fetched, s.now()); err != nil {
				return nil, err
			}
			return fetched, nil
		})
		if err != nil {
			return nil, err
		}
	}

	var response any
	if err := json.Unmarshal(body, &response); err != nil {
		return nil, fmt.Errorf("fundamentals: %s %s: %w", endpoint, symbol, err)
	}
	return response, nil
}

// FieldValues returns the current value of every field the condition reads
// for the symbol. A field whose path does not exist is left out, which makes
// every comparison with it false.
func (s *Service) FieldValues(ctx context.Context, cond *condition.Condition, symbol string, priority market.Priority) (Values, error) {
	values := Values{}
	responses := make(map[string]any)
	for _, operand := range cond.Operands() {
		field, ok := operand.(condition.Field)
		if !ok {
			continue
		}
		response, fetched := responses[field.Endpoint]
		if !fetched {
			var err error
			if response, err = s.Fundamentals(ctx, symbol, field.Endpoint, priority); err != nil {
				return nil, err
			}
			responses[field.Endpoint] = response
		}
		if value, ok := field.Resolve(response); ok {
			values[field.Key()] = value
		}
	}
	return values, nil
}
