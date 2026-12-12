package controller

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"alertengine/app/alert/repository"
	"alertengine/app/platform/httpserver"
)

// recordingLister answers with fixed alerts and remembers what it was asked.
type recordingLister struct {
	alerts []repository.Alert
	err    error

	calls  int
	userID string
	since  time.Time
	limit  int
}

func (l *recordingLister) List(_ context.Context, userID string, since time.Time, limit int) ([]repository.Alert, error) {
	l.calls++
	l.userID, l.since, l.limit = userID, since, limit
	return l.alerts, l.err
}

func get(lister Lister, path string) *httptest.ResponseRecorder {
	router := httpserver.NewRouter(slog.New(slog.NewTextHandler(io.Discard, nil)))
	New(lister).Register(router)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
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

func errorReason(t *testing.T, rec *httptest.ResponseRecorder) string {
	t.Helper()
	var reason string
	if err := json.Unmarshal(fields(t, rec, "error")["error"], &reason); err != nil || reason == "" {
		t.Fatalf("body %s, want {\"error\": \"<what is wrong>\"}", rec.Body)
	}
	return reason
}

func TestAlertsAreListedForTheUserInThePathWithTheDefaults(t *testing.T) {
	lister := &recordingLister{}

	rec := get(lister, "/users/trader-7/alerts")

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	if lister.calls != 1 || lister.userID != "trader-7" {
		t.Fatalf("store asked %d times for user %q, want once for trader-7", lister.calls, lister.userID)
	}
	if !lister.since.IsZero() {
		t.Errorf("since = %s, want the zero time when the query has none: every alert", lister.since)
	}
	if lister.limit != 1000 {
		t.Errorf("limit = %d, want the default 1000", lister.limit)
	}
}

func TestAlertsHaveTheDocumentedShape(t *testing.T) {
	lister := &recordingLister{alerts: []repository.Alert{
		{
			AlertID: "a_1", RuleID: "r_1", Symbol: "EUR/USD",
			TriggeredAt: time.Date(2026, 12, 12, 15, 0, 0, 120_000_000, time.UTC),
			DetectedAt:  time.Date(2026, 12, 12, 19, 0, 1, 0, time.FixedZone("+04", 4*3600)),
			Values:      json.RawMessage(`{"price": 1.0849, "rsi:1min:time_period=14": 71.5}`),
		},
		{
			AlertID: "a_2", RuleID: "r_2", Symbol: "EVAL:A",
			TriggeredAt: time.Date(2026, 12, 12, 15, 0, 2, 123_456_000, time.UTC),
			DetectedAt:  time.Date(2026, 12, 12, 15, 0, 3, 0, time.UTC),
			Values:      json.RawMessage(`{"price":2}`),
		},
	}}

	rec := get(lister, "/users/u1/alerts")

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	var alerts []map[string]json.RawMessage
	if err := json.Unmarshal(fields(t, rec, "alerts")["alerts"], &alerts); err != nil {
		t.Fatalf("alerts in %s is not an array of objects: %v", rec.Body, err)
	}
	want := []map[string]string{
		{
			"alert_id": `"a_1"`, "rule_id": `"r_1"`, "symbol": `"EUR/USD"`,
			"triggered_at": `"2026-12-12T15:00:00.120Z"`, "detected_at": `"2026-12-12T15:00:01.000Z"`,
			"values": `{"price":1.0849,"rsi:1min:time_period=14":71.5}`,
		},
		{
			"alert_id": `"a_2"`, "rule_id": `"r_2"`, "symbol": `"EVAL:A"`,
			"triggered_at": `"2026-12-12T15:00:02.123456Z"`, "detected_at": `"2026-12-12T15:00:03.000Z"`,
			"values": `{"price":2}`,
		},
	}
	if len(alerts) != len(want) {
		t.Fatalf("%d alerts in %s, want %d in the store's order", len(alerts), rec.Body, len(want))
	}
	for i, alert := range alerts {
		if len(alert) != len(want[i]) {
			t.Errorf("alert %d has the keys of %v, want exactly alert_id, rule_id, symbol, triggered_at, detected_at and values", i, alert)
		}
		for key, value := range want[i] {
			if string(alert[key]) != value {
				t.Errorf("alert %d: %s = %s, want %s", i, key, alert[key], value)
			}
		}
	}
}

func TestNoAlertsIsAnEmptyArray(t *testing.T) {
	rec := get(&recordingLister{}, "/users/u1/alerts")

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	if got := string(fields(t, rec, "alerts")["alerts"]); got != "[]" {
		t.Fatalf("alerts = %s, want [] and not null", got)
	}
}

func TestSinceIsReadAsAnRFC3339Time(t *testing.T) {
	cases := []struct {
		raw  string
		want time.Time
	}{
		{"2026-12-12T15:00:00Z", time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)},
		{"2026-12-12T15:00:00.120Z", time.Date(2026, 12, 12, 15, 0, 0, 120_000_000, time.UTC)},
		{"2026-12-12T15:00:00.123456789Z", time.Date(2026, 12, 12, 15, 0, 0, 123_456_789, time.UTC)},
		{"2026-12-12T19:00:00+04:00", time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC)},
	}
	for _, tc := range cases {
		t.Run(tc.raw, func(t *testing.T) {
			lister := &recordingLister{}

			rec := get(lister, "/users/u1/alerts?since="+url.QueryEscape(tc.raw))

			if rec.Code != http.StatusOK {
				t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
			}
			if !lister.since.Equal(tc.want) {
				t.Fatalf("store asked for alerts since %s, want %s", lister.since, tc.want)
			}
		})
	}
}

func TestABadSinceIs400AndTheStoreIsNotAsked(t *testing.T) {
	for _, raw := range []string{"yesterday", "2026-12-12", "2026-12-12 15:00:00", "1765551600", "2026-12-12T15:00:00"} {
		t.Run(raw, func(t *testing.T) {
			lister := &recordingLister{}

			rec := get(lister, "/users/u1/alerts?since="+url.QueryEscape(raw))

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status %d, body %s, want 400", rec.Code, rec.Body)
			}
			if reason := errorReason(t, rec); !strings.HasPrefix(reason, "since: ") || !strings.Contains(reason, raw) {
				t.Fatalf("error %q, want it to name the parameter since and the value %q", reason, raw)
			}
			if lister.calls != 0 {
				t.Fatalf("the store was asked %d times for a request that was refused", lister.calls)
			}
		})
	}
}

func TestLimitIsAnIntegerFrom1To10000(t *testing.T) {
	for raw, want := range map[string]int{"1": 1, "25": 25, "10000": 10000} {
		t.Run(raw, func(t *testing.T) {
			lister := &recordingLister{}

			rec := get(lister, "/users/u1/alerts?limit="+raw)

			if rec.Code != http.StatusOK {
				t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
			}
			if lister.limit != want {
				t.Fatalf("store asked for %d alerts, want %d", lister.limit, want)
			}
		})
	}
	for _, raw := range []string{"0", "-1", "10001", "ten", "1.5", "1e3", " 5"} {
		t.Run(raw, func(t *testing.T) {
			lister := &recordingLister{}

			rec := get(lister, "/users/u1/alerts?limit="+url.QueryEscape(raw))

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status %d, body %s, want 400", rec.Code, rec.Body)
			}
			if reason := errorReason(t, rec); !strings.HasPrefix(reason, "limit: ") || !strings.Contains(reason, "1 to 10000") {
				t.Fatalf("error %q, want it to name the parameter limit and its range 1 to 10000", reason)
			}
			if lister.calls != 0 {
				t.Fatalf("the store was asked %d times for a request that was refused", lister.calls)
			}
		})
	}
}

func TestSinceAndLimitReachTheStoreTogether(t *testing.T) {
	lister := &recordingLister{}

	rec := get(lister, "/users/u1/alerts?limit=5&since=2026-12-12T15:00:00Z")

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	if want := time.Date(2026, 12, 12, 15, 0, 0, 0, time.UTC); lister.userID != "u1" || !lister.since.Equal(want) || lister.limit != 5 {
		t.Fatalf("store asked for user %q since %s limit %d, want u1 since %s limit 5", lister.userID, lister.since, lister.limit, want)
	}
}

func TestAStoreFailureIs500WithoutTheCause(t *testing.T) {
	rec := get(&recordingLister{err: errors.New("pg: connection refused")}, "/users/u1/alerts")

	if rec.Code != http.StatusInternalServerError {
		t.Fatalf("status %d, body %s, want 500", rec.Code, rec.Body)
	}
	if reason := errorReason(t, rec); reason != "internal error" {
		t.Fatalf("error %q, want \"internal error\" and nothing about the cause", reason)
	}
}
