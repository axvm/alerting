package httpserver

import (
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func newTestRouter() *gin.Engine {
	router := NewRouter(slog.New(slog.NewTextHandler(io.Discard, nil)))
	router.GET("/boom", func(*gin.Context) { panic("boom") })
	return router
}

func TestRouterErrorsAreJSON(t *testing.T) {
	cases := []struct {
		name, method, path string
		status             int
	}{
		{"unknown path", http.MethodGet, "/nope", http.StatusNotFound},
		{"wrong method", http.MethodPost, "/boom", http.StatusMethodNotAllowed},
		{"panic", http.MethodGet, "/boom", http.StatusInternalServerError},
	}
	router := newTestRouter()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, httptest.NewRequest(tc.method, tc.path, nil))

			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			var body struct {
				Error string `json:"error"`
			}
			if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.Error == "" {
				t.Fatalf("body is not {\"error\": ...}: %q", rec.Body.String())
			}
		})
	}
}
