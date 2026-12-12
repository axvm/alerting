package httpserver

import (
	"errors"
	"io"
	"net/http"

	"github.com/gin-gonic/gin"
)

// Error writes the API's error shape: {"error": "..."}. The reason is written
// as is, without escaping < and > the way HTML-safe JSON would.
func Error(c *gin.Context, status int, reason string) {
	c.Abort()
	c.PureJSON(status, gin.H{"error": reason})
}

// Internal logs err with the request and answers 500 without leaking it.
func Internal(c *gin.Context, err error) {
	_ = c.Error(err)
	Error(c, http.StatusInternalServerError, "internal error")
}

// ReadBody reads at most limit bytes of the request body. On failure it has
// already answered and returns false.
func ReadBody(c *gin.Context, limit int64) ([]byte, bool) {
	body, err := io.ReadAll(http.MaxBytesReader(c.Writer, c.Request.Body, limit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			Error(c, http.StatusRequestEntityTooLarge, "request body is larger than the limit")
			return nil, false
		}
		Error(c, http.StatusBadRequest, "could not read the request body")
		return nil, false
	}
	return body, true
}
