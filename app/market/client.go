// Package market is the Twelve Data REST client. Every call goes through it,
// and so through one credit meter.
package market

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"time"
)

// timeSeriesCost is what one /time_series call costs in credits.
const timeSeriesCost = 1

// maxAttempts bounds how many minutes a call waits out before giving up.
const maxAttempts = 3

// ErrNoAPIKey means the client has no key and cannot call the API.
var ErrNoAPIKey = errors.New("TWELVEDATA_API_KEY is not set, market data is unavailable")

// APIError is an error the API reported, such as an unknown symbol.
type APIError struct {
	Code    int
	Message string
}

func (e *APIError) Error() string { return fmt.Sprintf("twelve data: %d %s", e.Code, e.Message) }

// IsRequestError reports whether err is the API refusing the request itself,
// for example an unknown symbol, as opposed to failing to serve it.
func IsRequestError(err error) bool {
	var apiErr *APIError
	return errors.As(err, &apiErr) && (apiErr.Code == http.StatusBadRequest || apiErr.Code == http.StatusNotFound)
}

// Meter accounts for API credits.
type Meter interface {
	Acquire(ctx context.Context, priority Priority, credits int) error
	Exhausted(ctx context.Context) error
}

// Candle is a candle's start and close.
type Candle struct {
	Start time.Time
	Close float64
}

// Client calls the Twelve Data REST API.
type Client struct {
	baseURL string
	apiKey  string
	http    *http.Client
	meter   Meter
}

// NewClient returns a client for the API at baseURL.
func NewClient(baseURL, apiKey string, meter Meter) *Client {
	return &Client{baseURL: baseURL, apiKey: apiKey, http: &http.Client{Timeout: 30 * time.Second}, meter: meter}
}

// TimeSeries returns up to size of the symbol's most recent candles at the
// interval, oldest first, with times in UTC. The newest one may still be
// open.
func (c *Client) TimeSeries(ctx context.Context, symbol, interval string, size int, priority Priority) ([]Candle, error) {
	query := url.Values{
		"symbol":     {symbol},
		"interval":   {interval},
		"outputsize": {strconv.Itoa(size)},
		"timezone":   {"UTC"},
	}
	var body struct {
		Values []struct {
			Datetime string `json:"datetime"`
			Close    string `json:"close"`
		} `json:"values"`
	}
	if err := c.get(ctx, "/time_series", query, timeSeriesCost, priority, &body); err != nil {
		return nil, err
	}

	candles := make([]Candle, 0, len(body.Values))
	for _, row := range body.Values {
		start, err := parseTime(row.Datetime)
		if err != nil {
			return nil, fmt.Errorf("twelve data: time_series %s: %w", symbol, err)
		}
		closePrice, err := strconv.ParseFloat(row.Close, 64)
		if err != nil {
			return nil, fmt.Errorf("twelve data: time_series %s: close %q is not a number", symbol, row.Close)
		}
		candles = append(candles, Candle{Start: start, Close: closePrice})
	}
	sort.Slice(candles, func(i, j int) bool { return candles[i].Start.Before(candles[j].Start) })
	return candles, nil
}

// Instrument is what the API calls an instrument: its own spelling of the
// symbol and of the exchange it trades on.
type Instrument struct {
	Symbol   string
	Exchange string
}

// Instrument looks a symbol up. The symbol may name an exchange after a
// colon, "BTC/USD:Coinbase Pro", in any case; the answer has both parts the
// way the API spells them, which is what the price stream insists on. A
// symbol or exchange the API does not know is a request error.
func (c *Client) Instrument(ctx context.Context, symbol string, priority Priority) (Instrument, error) {
	query := url.Values{"symbol": {symbol}, "interval": {"1day"}, "outputsize": {"1"}}
	var body struct {
		Meta struct {
			Symbol   string `json:"symbol"`
			Exchange string `json:"exchange"`
		} `json:"meta"`
	}
	if err := c.get(ctx, "/time_series", query, timeSeriesCost, priority, &body); err != nil {
		return Instrument{}, err
	}
	if body.Meta.Symbol == "" {
		return Instrument{}, fmt.Errorf("twelve data: time_series %s: the answer names no symbol", symbol)
	}
	return Instrument{Symbol: body.Meta.Symbol, Exchange: body.Meta.Exchange}, nil
}

func parseTime(text string) (time.Time, error) {
	for _, layout := range []string{"2006-01-02", "2006-01-02 15:04:05"} {
		if t, err := time.ParseInLocation(layout, text, time.UTC); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("datetime %q is in an unknown format", text)
}

// get performs one metered call and decodes its JSON into out. When the API
// answers that the minute's credits are used up, it marks the minute spent
// and tries again in the next one.
func (c *Client) get(ctx context.Context, path string, query url.Values, credits int, priority Priority, out any) error {
	if c.apiKey == "" {
		return ErrNoAPIKey
	}
	for attempt := 1; ; attempt++ {
		if err := c.meter.Acquire(ctx, priority, credits); err != nil {
			return err
		}
		err := c.once(ctx, path, query, out)
		var apiErr *APIError
		if !errors.As(err, &apiErr) || apiErr.Code != http.StatusTooManyRequests {
			return err
		}
		if markErr := c.meter.Exhausted(ctx); markErr != nil {
			return markErr
		}
		if attempt == maxAttempts {
			return err
		}
	}
}

func (c *Client) once(ctx context.Context, path string, query url.Values, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+path+"?"+query.Encode(), nil)
	if err != nil {
		return fmt.Errorf("twelve data: %w", err)
	}
	// The key travels in a header so that it never appears in a logged URL.
	req.Header.Set("Authorization", "apikey "+c.apiKey)

	resp, err := c.http.Do(req)
	if err != nil {
		return fmt.Errorf("twelve data: %s: %w", path, err)
	}
	defer func() { _ = resp.Body.Close() }()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 32<<20))
	if err != nil {
		return fmt.Errorf("twelve data: %s: read: %w", path, err)
	}

	// The API reports errors in the body, at times with HTTP 200.
	var status struct {
		Code    int    `json:"code"`
		Message string `json:"message"`
		Status  string `json:"status"`
	}
	_ = json.Unmarshal(raw, &status)
	switch {
	case status.Status == "error" && status.Code != 0:
		return &APIError{Code: status.Code, Message: status.Message}
	case resp.StatusCode != http.StatusOK:
		return &APIError{Code: resp.StatusCode, Message: http.StatusText(resp.StatusCode)}
	}
	if err := json.Unmarshal(raw, out); err != nil {
		return fmt.Errorf("twelve data: %s: decode: %w", path, err)
	}
	return nil
}
