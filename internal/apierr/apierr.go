// Package apierr is the error shape shared by the management API, MCP and
// the analytical store.
package apierr

import (
	"net/http"
	"strconv"
)

// Error is returned to API callers as {"error", "code", "hint", "field"}.
type Error struct {
	Message    string `json:"error"`
	Code       string `json:"code,omitempty"`
	Hint       string `json:"hint,omitempty"`
	Field      string `json:"field,omitempty"`
	status     int
	retryAfter int
}

func (e *Error) Error() string { return e.Message }

// GetStatus is the HTTP status; Huma reads it through this method name.
func (e *Error) GetStatus() int { return e.status }

// GetHeaders lets Huma send retry guidance with a temporary error.
func (e *Error) GetHeaders() http.Header {
	if e.retryAfter == 0 {
		return nil
	}
	return http.Header{"Retry-After": {strconv.Itoa(e.retryAfter)}}
}

// New returns a plain API error.
func New(status int, message string) error { return &Error{Message: message, status: status} }

// Detailed returns an API error with a machine code and a repair hint.
func Detailed(status int, code, message, hint, field string) error {
	return &Error{status: status, Code: code, Message: message, Hint: hint, Field: field}
}

func Retryable(code, message, hint string, seconds int) error {
	return &Error{status: http.StatusServiceUnavailable, Code: code, Message: message, Hint: hint, retryAfter: seconds}
}

// WorkerLimited is the public refusal used for hosted worker resource limits.
func WorkerLimited(seconds int) *Error {
	return &Error{status: http.StatusTooManyRequests, Code: "worker_limited", Message: "analytics query concurrency limit reached",
		Hint: "Retry after active analytical work finishes.", retryAfter: seconds}
}
