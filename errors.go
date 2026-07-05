package cohorly

import (
	"errors"
	"fmt"
	"net/http"
	"time"
)

// ErrInvalidToken indicates the server rejected the project token (HTTP 401).
// It is surfaced via errors.Is on the *HTTPError returned by API calls.
var ErrInvalidToken = errors.New("cohorly: invalid token")

// HTTPError is returned for any non-2xx response from the Cohorly server.
type HTTPError struct {
	// Status is the HTTP status code.
	Status int
	// Body is the raw response body (truncated to 64 KiB).
	Body string
	// RetryAfter is the parsed Retry-After header on 429 responses, or 0
	// when the header is absent.
	RetryAfter time.Duration
}

// Error implements the error interface.
func (e *HTTPError) Error() string {
	return fmt.Sprintf("cohorly: unexpected status %d: %s", e.Status, e.Body)
}

// Unwrap maps 401 responses to ErrInvalidToken so that
// errors.Is(err, cohorly.ErrInvalidToken) works.
func (e *HTTPError) Unwrap() error {
	if e.Status == http.StatusUnauthorized {
		return ErrInvalidToken
	}
	return nil
}
