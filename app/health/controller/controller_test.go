package controller

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
)

type pinger struct{ err error }

func (p pinger) Ping(context.Context) error { return p.err }

func serve(dependencies map[string]Pinger, path string) *httptest.ResponseRecorder {
	gin.SetMode(gin.ReleaseMode)
	router := gin.New()
	New(dependencies).Register(router)
	rec := httptest.NewRecorder()
	router.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	return rec
}

func TestReadyWhenDependenciesAnswer(t *testing.T) {
	rec := serve(map[string]Pinger{"postgres": pinger{}, "kafka": pinger{}}, "/readyz")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
}

func TestNotReadyNamesTheFailedDependency(t *testing.T) {
	rec := serve(map[string]Pinger{"postgres": pinger{}, "kafka": pinger{err: errors.New("connection refused")}}, "/readyz")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, body %s", rec.Code, rec.Body)
	}
	if body := rec.Body.String(); !strings.Contains(body, `"kafka":"connection refused"`) || !strings.Contains(body, `"error"`) {
		t.Fatalf("body does not name the failed dependency: %s", body)
	}
}

func TestLiveIgnoresDependencies(t *testing.T) {
	rec := serve(map[string]Pinger{"kafka": pinger{err: errors.New("down")}}, "/healthz")
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d", rec.Code)
	}
}
