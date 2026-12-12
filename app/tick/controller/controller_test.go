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
	"time"

	"github.com/gin-gonic/gin"

	"alertengine/app/event"
	"alertengine/app/platform/httpserver"
	"alertengine/app/tick/service"
)

// post sends a request through the controller's handlers with a stand-in
// for the submit handler, and returns the status.
func post(token, authorization string) int {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	c := New(nil, token)
	router.POST("/eval/ticks", c.handlers(func(ctx *gin.Context) { ctx.Status(http.StatusOK) })...)

	req := httptest.NewRequest(http.MethodPost, "/eval/ticks", nil)
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
	return rec.Code
}

func TestWithoutATokenNothingIsChecked(t *testing.T) {
	for _, authorization := range []string{"", "Bearer anything", "Basic abc"} {
		if code := post("", authorization); code != http.StatusOK {
			t.Errorf("no token configured, Authorization %q: status %d, want 200", authorization, code)
		}
	}
}

func TestWithATokenOnlyThatTokenPasses(t *testing.T) {
	cases := map[string]int{
		"Bearer secret": http.StatusOK,
		"":              http.StatusUnauthorized,
		"Bearer wrong":  http.StatusUnauthorized,
		"Bearer ":       http.StatusUnauthorized,
		"secret":        http.StatusUnauthorized,
	}
	for authorization, want := range cases {
		if code := post("secret", authorization); code != want {
			t.Errorf("Authorization %q: status %d, want %d", authorization, code, want)
		}
	}
}

// fakeEngine stands in for the topic and the engine behind it: it records
// what was published and answers every batch at once with a fixed outcome.
type fakeEngine struct {
	published  []event.Envelope
	publishErr error
	// silent is an engine that never reports on a batch.
	silent    bool
	rejection string
	resultErr error
}

func (f *fakeEngine) Publish(_ context.Context, envelopes ...event.Envelope) error {
	if f.publishErr != nil {
		return f.publishErr
	}
	f.published = append(f.published, envelopes...)
	return nil
}

func (f *fakeEngine) Result(_ context.Context, batchID string) (int, string, bool, error) {
	switch {
	case f.resultErr != nil:
		return 0, "", false, f.resultErr
	case f.silent:
		return 0, "", false, nil
	case f.rejection != "":
		return 0, f.rejection, true, nil
	}
	for _, e := range f.published {
		if e.BatchID == batchID {
			return len(e.Ticks), "", true, nil
		}
	}
	return 0, "", false, nil
}

const twoTicks = `{"ticks": [
	{"symbol": "EVAL:A", "price": 1.0849, "timestamp": "2026-12-12T15:00:00.120Z"},
	{"symbol": "EVAL:B", "price": 1.0852, "timestamp": "2026-12-12T15:00:00.480Z"}]}`

// submit posts body to the registered endpoint of a controller over the
// real tick service, which waits up to wait for the fake engine.
func submit(engine *fakeEngine, wait time.Duration, token, authorization string, body io.Reader) *httptest.ResponseRecorder {
	router := httpserver.NewRouter(slog.New(slog.NewTextHandler(io.Discard, nil)))
	New(service.New(engine, engine, wait), token).Register(router)

	req := httptest.NewRequest(http.MethodPost, "/eval/ticks", body)
	if authorization != "" {
		req.Header.Set("Authorization", authorization)
	}
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, req)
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

func TestSubmitAnswers200WithTheNumberOfTicksTheEngineApplied(t *testing.T) {
	engine := &fakeEngine{}

	rec := submit(engine, time.Minute, "", "", strings.NewReader(twoTicks))

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	if got := string(fields(t, rec, "accepted")["accepted"]); got != "2" {
		t.Fatalf("accepted = %s, want 2", got)
	}
	if len(engine.published) != 1 || engine.published[0].Type != event.TypeTicks || len(engine.published[0].Ticks) != 2 {
		t.Fatalf("published %+v, want the request as one ticks message with both ticks", engine.published)
	}
}

func TestSubmitOfNoTicksAnswers200WithoutPublishing(t *testing.T) {
	engine := &fakeEngine{}

	rec := submit(engine, time.Minute, "", "", strings.NewReader(`{"ticks": []}`))

	if rec.Code != http.StatusOK {
		t.Fatalf("status %d, body %s, want 200", rec.Code, rec.Body)
	}
	if got := string(fields(t, rec, "accepted")["accepted"]); got != "0" {
		t.Fatalf("accepted = %s, want 0", got)
	}
	if len(engine.published) != 0 {
		t.Fatalf("published %+v for a request without ticks", engine.published)
	}
}

func TestSubmitAnswers400WithTheReasonAndPublishesNothing(t *testing.T) {
	cases := []struct {
		name, body, reason string
	}{
		{"empty body", ``, "not a valid ticks request"},
		{"broken JSON", `{"ticks": [`, "not a valid ticks request"},
		{"no ticks key", `{}`, "ticks: required"},
		{"a live symbol", `{"ticks": [{"symbol": "BTC/USD", "price": 1, "timestamp": "2026-12-12T15:00:00Z"}]}`, `ticks[0].symbol: "BTC/USD" does not start with EVAL:`},
		{"a bad timestamp in the second tick", `{"ticks": [
			{"symbol": "EVAL:A", "price": 1, "timestamp": "2026-12-12T15:00:00Z"},
			{"symbol": "EVAL:A", "price": 1, "timestamp": "yesterday"}]}`, `ticks[1].timestamp: "yesterday" is not an RFC 3339 time`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := &fakeEngine{}

			rec := submit(engine, time.Minute, "", "", strings.NewReader(tc.body))

			if rec.Code != http.StatusBadRequest {
				t.Fatalf("status %d, body %s, want 400", rec.Code, rec.Body)
			}
			if reason := errorReason(t, rec); !strings.Contains(reason, tc.reason) {
				t.Fatalf("error %q, want it to contain %q", reason, tc.reason)
			}
			if len(engine.published) != 0 {
				t.Fatalf("published %+v for a request that was refused", engine.published)
			}
		})
	}
}

func TestSubmitAnswers400WithTheEnginesOwnReasonWhenItRejectsTheBatch(t *testing.T) {
	engine := &fakeEngine{rejection: "ticks[1]: EVAL:A timestamp 2026-12-12T15:00:00.100Z is before the previous tick"}

	rec := submit(engine, time.Minute, "", "", strings.NewReader(twoTicks))

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("status %d, body %s, want 400", rec.Code, rec.Body)
	}
	if reason := errorReason(t, rec); reason != engine.rejection {
		t.Fatalf("error %q, want the engine's reason %q", reason, engine.rejection)
	}
}

func TestSubmitAnswers503WhenTheEngineDoesNotConfirmInTime(t *testing.T) {
	engine := &fakeEngine{silent: true}

	rec := submit(engine, 20*time.Millisecond, "", "", strings.NewReader(twoTicks))

	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status %d, body %s, want 503", rec.Code, rec.Body)
	}
	if reason := errorReason(t, rec); reason != service.ErrNotConfirmed.Error() {
		t.Fatalf("error %q, want %q", reason, service.ErrNotConfirmed)
	}
}

func TestSubmitAnswers500WithoutTheCauseOnAnyOtherFailure(t *testing.T) {
	cases := map[string]*fakeEngine{
		"the ticks cannot be published": {publishErr: errors.New("kafka: broker down")},
		"the result cannot be read":     {resultErr: errors.New("pg: connection refused")},
	}
	for name, engine := range cases {
		t.Run(name, func(t *testing.T) {
			rec := submit(engine, time.Minute, "", "", strings.NewReader(twoTicks))

			if rec.Code != http.StatusInternalServerError {
				t.Fatalf("status %d, body %s, want 500", rec.Code, rec.Body)
			}
			if reason := errorReason(t, rec); reason != "internal error" {
				t.Fatalf("error %q, want \"internal error\" and nothing about the cause", reason)
			}
		})
	}
}

// zeros is an endless body.
type zeros struct{}

func (zeros) Read(p []byte) (int, error) {
	clear(p)
	return len(p), nil
}

func TestSubmitAnswers413ForABodyOverTheLimit(t *testing.T) {
	engine := &fakeEngine{}

	rec := submit(engine, time.Minute, "", "", io.LimitReader(zeros{}, maxBodyBytes+1))

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status %d, want 413 for a body over %d bytes", rec.Code, maxBodyBytes)
	}
	errorReason(t, rec)
	if len(engine.published) != 0 {
		t.Fatalf("published %+v for a body that was refused", engine.published)
	}
}

func TestTheRegisteredEndpointChecksTheTokenBeforeReadingTheTicks(t *testing.T) {
	cases := []struct {
		authorization string
		status        int
		reason        string
	}{
		{"", http.StatusUnauthorized, "missing Authorization header"},
		{"Basic c2VjcmV0", http.StatusUnauthorized, "Bearer <token>"},
		{"Bearer wrong", http.StatusUnauthorized, "not valid"},
		{"Bearer secret", http.StatusOK, ""},
	}
	for _, tc := range cases {
		t.Run("Authorization "+tc.authorization, func(t *testing.T) {
			engine := &fakeEngine{}

			rec := submit(engine, time.Minute, "secret", tc.authorization, strings.NewReader(twoTicks))

			if rec.Code != tc.status {
				t.Fatalf("status %d, body %s, want %d", rec.Code, rec.Body, tc.status)
			}
			if tc.status == http.StatusOK {
				if len(engine.published) != 1 {
					t.Fatalf("published %d messages with the right token, want 1", len(engine.published))
				}
				return
			}
			if reason := errorReason(t, rec); !strings.Contains(reason, tc.reason) {
				t.Fatalf("error %q, want it to contain %q", reason, tc.reason)
			}
			if len(engine.published) != 0 {
				t.Fatalf("published %+v for a request without the token", engine.published)
			}
		})
	}
}
