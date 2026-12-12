package market

import (
	"context"
	"encoding/json"
	"net/url"
	"slices"
)

// fundamentalCosts lists the fundamentals endpoints rules may read through
// the field operand, with what one call per symbol costs in credits. On the
// hackathon key every call to any endpoint costs one credit (TASK.md); the
// public price list charges 10 to 100 for these. A new endpoint is added
// here and nowhere else.
var fundamentalCosts = map[string]int{
	"profile":          1,
	"dividends":        1,
	"splits":           1,
	"earnings":         1,
	"statistics":       1,
	"income_statement": 1,
	"balance_sheet":    1,
	"cash_flow":        1,
}

// FundamentalEndpoints returns the supported fundamentals endpoints, sorted.
func FundamentalEndpoints() []string {
	names := make([]string, 0, len(fundamentalCosts))
	for name := range fundamentalCosts {
		names = append(names, name)
	}
	slices.Sort(names)
	return names
}

// IsFundamental reports whether endpoint is a supported fundamentals
// endpoint.
func IsFundamental(endpoint string) bool {
	_, ok := fundamentalCosts[endpoint]
	return ok
}

// Fundamentals returns the endpoint's response for the symbol as the API
// sent it.
func (c *Client) Fundamentals(ctx context.Context, endpoint, symbol string, priority Priority) (json.RawMessage, error) {
	cost, ok := fundamentalCosts[endpoint]
	if !ok {
		return nil, &APIError{Code: 400, Message: "unsupported fundamentals endpoint " + endpoint}
	}
	var body json.RawMessage
	if err := c.get(ctx, "/"+endpoint, url.Values{"symbol": {symbol}}, cost, priority, &body); err != nil {
		return nil, err
	}
	return body, nil
}

// FundamentalCost returns what one call to the endpoint costs in credits.
func FundamentalCost(endpoint string) int {
	return fundamentalCosts[endpoint]
}
