package controller

import (
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

func get(t *testing.T, path string) *httptest.ResponseRecorder {
	t.Helper()
	gin.SetMode(gin.TestMode)
	router := gin.New()
	New().Register(router)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestIndexServesThePage(t *testing.T) {
	rec := get(t, "/")

	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	if got := rec.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Errorf("Content-Type = %q, want text/html; charset=utf-8", got)
	}
	if got := rec.Header().Get("Content-Security-Policy"); !strings.Contains(got, "default-src 'none'") {
		t.Errorf("Content-Security-Policy = %q, want one that starts from default-src 'none'", got)
	}
	body := rec.Body.String()
	if !strings.HasPrefix(body, "<!DOCTYPE html>") {
		t.Errorf("body does not start with <!DOCTYPE html>: %.40q", body)
	}
	for _, want := range []string{"/rules", "/alerts", "/backtest", "</html>"} {
		if !strings.Contains(body, want) {
			t.Errorf("page does not mention %q", want)
		}
	}
}

// The page must work on a machine with no internet access: every byte it
// needs is in the one response.
func TestPageReferencesNoExternalOrigins(t *testing.T) {
	body := get(t, "/").Body.String()

	external := regexp.MustCompile(`(?i)(https?:|wss?:)?//[a-z0-9][a-z0-9.-]*\.[a-z]{2,}`)
	if found := external.FindAllString(body, -1); len(found) > 0 {
		t.Errorf("page references external origins: %q", found)
	}
	loaders := regexp.MustCompile(`(?i)<script[^>]+src=|<link[^>]+rel=["']?stylesheet|@import|<iframe|<img[^>]+src=`)
	if found := loaders.FindAllString(body, -1); len(found) > 0 {
		t.Errorf("page loads separate resources: %q", found)
	}
}

func TestPageNeverUsesBlockingDialogs(t *testing.T) {
	body := get(t, "/").Body.String()

	dialogs := regexp.MustCompile(`\b(alert|confirm|prompt)\(`)
	if found := dialogs.FindAllString(body, -1); len(found) > 0 {
		t.Errorf("page calls blocking dialogs: %q", found)
	}
}

func TestOnlyTheRootIsServed(t *testing.T) {
	if rec := get(t, "/index.html"); rec.Code != http.StatusNotFound {
		t.Errorf("GET /index.html = %d, want 404", rec.Code)
	}
}
