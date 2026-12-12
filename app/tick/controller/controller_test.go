package controller

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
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
