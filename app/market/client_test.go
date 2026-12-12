package market

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// meter records how the client spends credits.
type meter struct {
	acquired   []Priority
	credits    int
	exhausted  int
	acquireErr error
}

func (m *meter) Acquire(_ context.Context, p Priority, credits int) error {
	if m.acquireErr != nil {
		return m.acquireErr
	}
	m.credits += credits
	m.acquired = append(m.acquired, p)
	return nil
}

func (m *meter) Exhausted(context.Context) error {
	m.exhausted++
	return nil
}

func serve(t *testing.T, handler http.HandlerFunc) (*Client, *meter) {
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	m := &meter{}
	return NewClient(server.URL, "secret", m), m
}

func TestTimeSeriesParsesAndSortsOldestFirst(t *testing.T) {
	client, m := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/time_series" || r.URL.Query().Get("symbol") != "EUR/USD" || r.URL.Query().Get("interval") != "1day" ||
			r.URL.Query().Get("outputsize") != "3" || r.URL.Query().Get("timezone") != "UTC" {
			t.Errorf("unexpected request: %s", r.URL)
		}
		if r.Header.Get("Authorization") != "apikey secret" || r.URL.Query().Get("apikey") != "" {
			t.Errorf("the key must travel in the Authorization header only, got header %q and URL %s", r.Header.Get("Authorization"), r.URL)
		}
		_, _ = w.Write([]byte(`{"meta":{"symbol":"EUR/USD"},"status":"ok","values":[
			{"datetime":"2026-12-11","open":"1.09","close":"1.0921"},
			{"datetime":"2026-12-10","open":"1.08","close":"1.0903"},
			{"datetime":"2026-12-09","open":"1.07","close":"1.0880"}]}`))
	})

	candles, err := client.TimeSeries(context.Background(), "EUR/USD", "1day", 3, Interactive)
	if err != nil {
		t.Fatal(err)
	}
	if len(candles) != 3 || candles[0].Close != 1.0880 || candles[2].Close != 1.0921 {
		t.Fatalf("candles = %+v", candles)
	}
	if want := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC); !candles[0].Start.Equal(want) {
		t.Fatalf("first candle starts %v, want %v", candles[0].Start, want)
	}
	if len(m.acquired) != 1 || m.acquired[0] != Interactive {
		t.Fatalf("one call must cost one credit at the caller's priority, got %v", m.acquired)
	}
}

func TestTimeSeriesParsesIntradayTimes(t *testing.T) {
	client, _ := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"status":"ok","values":[{"datetime":"2026-12-12 15:05:00","close":"50123.5"}]}`))
	})
	candles, err := client.TimeSeries(context.Background(), "BTC/USD", "5min", 1, Background)
	if err != nil {
		t.Fatal(err)
	}
	if want := time.Date(2026, 12, 12, 15, 5, 0, 0, time.UTC); !candles[0].Start.Equal(want) {
		t.Fatalf("start = %v, want %v", candles[0].Start, want)
	}
}

func TestOutOfCreditsWaitsForTheMeterInsteadOfRetryingBlindly(t *testing.T) {
	var calls atomic.Int32
	client, m := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		if calls.Add(1) == 1 {
			// As the API does: an error body, here even with HTTP 200.
			_, _ = w.Write([]byte(`{"code":429,"message":"You have run out of API credits for the current minute.","status":"error"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"ok","values":[{"datetime":"2026-12-11","close":"1"}]}`))
	})

	candles, err := client.TimeSeries(context.Background(), "AAPL", "1day", 1, Interactive)
	if err != nil || len(candles) != 1 {
		t.Fatalf("got %v, %v; want success on the second attempt", candles, err)
	}
	if m.exhausted != 1 {
		t.Fatalf("the minute was marked spent %d times, want 1", m.exhausted)
	}
	if len(m.acquired) != 2 {
		t.Fatalf("the retry must go back through the meter, which is where it waits: %d acquisitions", len(m.acquired))
	}
}

func TestOutOfCreditsGivesUpAfterAFewMinutes(t *testing.T) {
	var calls atomic.Int32
	client, m := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		calls.Add(1)
		w.WriteHeader(http.StatusTooManyRequests)
	})
	_, err := client.TimeSeries(context.Background(), "AAPL", "1day", 1, Interactive)
	var apiErr *APIError
	if !errors.As(err, &apiErr) || apiErr.Code != http.StatusTooManyRequests {
		t.Fatalf("err = %v, want the 429", err)
	}
	if calls.Load() != maxAttempts || m.exhausted != maxAttempts {
		t.Fatalf("calls %d, exhausted %d, want %d each", calls.Load(), m.exhausted, maxAttempts)
	}
}

func TestUnknownSymbolIsARequestError(t *testing.T) {
	client, m := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":404,"message":"**symbol** not found: NOPE","status":"error"}`))
	})
	_, err := client.TimeSeries(context.Background(), "NOPE", "1day", 1, Interactive)
	if !IsRequestError(err) {
		t.Fatalf("err = %v, want a request error", err)
	}
	if m.exhausted != 0 || len(m.acquired) != 1 {
		t.Fatalf("an unknown symbol must not be retried: %+v", m)
	}
}

func TestServerFailureIsNotARequestError(t *testing.T) {
	client, _ := serve(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusBadGateway) })
	_, err := client.TimeSeries(context.Background(), "AAPL", "1day", 1, Interactive)
	if err == nil || IsRequestError(err) {
		t.Fatalf("err = %v, want a failure that is not the caller's fault", err)
	}
}

func TestNoCallWithoutAKeyOrACredit(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { calls.Add(1) }))
	t.Cleanup(server.Close)

	if _, err := NewClient(server.URL, "", &meter{}).TimeSeries(context.Background(), "AAPL", "1day", 1, Interactive); !errors.Is(err, ErrNoAPIKey) {
		t.Fatalf("without a key: %v", err)
	}
	refused := errors.New("no credit")
	if _, err := NewClient(server.URL, "k", &meter{acquireErr: refused}).TimeSeries(context.Background(), "AAPL", "1day", 1, Interactive); !errors.Is(err, refused) {
		t.Fatalf("without a credit: %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("the API was called %d times", calls.Load())
	}
}

func TestFundamentalsCostTheirEndpointsCredits(t *testing.T) {
	client, m := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/earnings" || r.URL.Query().Get("symbol") != "AAPL" {
			t.Errorf("unexpected request: %s", r.URL)
		}
		_, _ = w.Write([]byte(`{"meta":{"symbol":"AAPL"},"earnings":[{"eps_actual":2.1}],"status":"ok"}`))
	})
	body, err := client.Fundamentals(context.Background(), "earnings", "AAPL", Background)
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != `{"meta":{"symbol":"AAPL"},"earnings":[{"eps_actual":2.1}],"status":"ok"}` {
		t.Fatalf("body = %s", body)
	}
	if m.credits != 1 || m.acquired[0] != Background {
		t.Fatalf("an /earnings call took %d credits, want 1", m.credits)
	}
}

// The task prices every call at one credit, fundamentals included.
func TestEveryFundamentalsEndpointCostsOneCredit(t *testing.T) {
	for _, endpoint := range FundamentalEndpoints() {
		if cost := FundamentalCost(endpoint); cost != 1 {
			t.Errorf("%s costs %d credits, want 1", endpoint, cost)
		}
	}
}

func TestFundamentalsRefuseUnknownEndpointsWithoutACall(t *testing.T) {
	client, m := serve(t, func(http.ResponseWriter, *http.Request) { t.Error("the API was called") })
	_, err := client.Fundamentals(context.Background(), "time_series", "AAPL", Interactive)
	if !IsRequestError(err) || m.credits != 0 {
		t.Fatalf("err = %v, credits = %d", err, m.credits)
	}
	if IsFundamental("time_series") || !IsFundamental("statistics") {
		t.Fatal("IsFundamental disagrees with the endpoint table")
	}
}

func TestPressReleases(t *testing.T) {
	client, m := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/press_releases" || r.URL.Query().Get("symbol") != "AAPL" {
			t.Errorf("unexpected request: %s", r.URL)
		}
		_, _ = w.Write([]byte(`{"pagination":{"current_page":1},"press_releases":[
			{"id":"20261203FL11710","datetime":"2026-12-03T14:57:00Z","title":"First","body":"<p>long</p>"},
			{"id":"","datetime":"2026-12-02T10:00:00Z","title":"no id"},
			{"id":"20261111LN94956","datetime":"2026-11-11T13:37:00Z","title":"Second"}],"status":"ok"}`))
	})
	news, err := client.PressReleases(context.Background(), "AAPL", Background)
	if err != nil {
		t.Fatal(err)
	}
	if len(news) != 2 || news[0].ID != "20261203FL11710" || news[0].Title != "First" ||
		!news[0].Published.Equal(time.Date(2026, 12, 3, 14, 57, 0, 0, time.UTC)) || news[1].ID != "20261111LN94956" {
		t.Fatalf("news = %+v", news)
	}
	if m.credits != 1 {
		t.Fatalf("took %d credits, want 1", m.credits)
	}
}

func TestPressReleasesForASymbolWithoutNews(t *testing.T) {
	client, _ := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"pagination":{"current_page":1},"press_releases":[],"status":"ok"}`))
	})
	if news, err := client.PressReleases(context.Background(), "SPY", Background); err != nil || len(news) != 0 {
		t.Fatalf("news = %+v, err = %v", news, err)
	}
}

func TestInstrumentReturnsTheAPIsSpellingOfSymbolAndExchange(t *testing.T) {
	client, m := serve(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/time_series" || r.URL.Query().Get("symbol") != "BTC/USD:COINBASE PRO" || r.URL.Query().Get("outputsize") != "1" {
			t.Errorf("unexpected request: %s", r.URL)
		}
		_, _ = w.Write([]byte(`{"meta":{"symbol":"BTC/USD","interval":"1day","exchange":"Coinbase Pro","type":"Digital Currency"},"values":[{"datetime":"2026-12-12","close":"48000"}],"status":"ok"}`))
	})
	got, err := client.Instrument(context.Background(), "BTC/USD:COINBASE PRO", Interactive)
	if err != nil || got.Symbol != "BTC/USD" || got.Exchange != "Coinbase Pro" {
		t.Fatalf("instrument = %+v, err %v", got, err)
	}
	if m.credits != 1 || m.acquired[0] != Interactive {
		t.Fatalf("the lookup took %d credits at priority %v, want 1 interactive", m.credits, m.acquired)
	}
}

func TestInstrumentTheAPIDoesNotKnowIsARequestError(t *testing.T) {
	client, _ := serve(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"code":404,"message":"**symbol** or **figi** parameter is missing or invalid.","status":"error"}`))
	})
	if _, err := client.Instrument(context.Background(), "BTC/USD:KRAKEN", Interactive); !IsRequestError(err) {
		t.Fatalf("err = %v, want a request error", err)
	}
}
