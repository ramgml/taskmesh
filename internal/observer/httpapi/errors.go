package httpapi

// Error envelope and HTTP mapping of the observer API (API-005, API-006,
// API-007). Messages never carry a DSN, SQL, stack traces or tokens.

import (
	"encoding/json"
	"net/http"
)

// Domain error codes of observer API v1 (API-006).
const (
	codeInvalidRequest      = "invalid_request"
	codeUnauthorized        = "unauthorized"
	codeForbidden           = "forbidden"
	codeNotFound            = "not_found"
	codeIdempotencyConflict = "idempotency_conflict"
	codeStaleRevision       = "stale_revision"
	codeAlreadyClaimed      = "already_claimed"
	codeLeaseExpired        = "lease_expired"
	codeStaleClaimToken     = "stale_claim_token"
	codeTaskNotReviewable   = "task_not_reviewable"
	codeSourceUnavailable   = "source_unavailable"
)

// Transport-level codes. They are not domain outcomes (API-006).
const (
	codeInternalError = "internal_error"
	codeRateLimited   = "rate_limited"
)

// apiError is the JSON error envelope (API-005).
type apiError struct {
	Code    string         `json:"code"`
	Message string         `json:"message"`
	Details map[string]any `json:"details,omitempty"`
}

// statusForCode maps a domain code to HTTP (API-007).
func statusForCode(code string) int {
	switch code {
	case codeInvalidRequest:
		return http.StatusBadRequest
	case codeUnauthorized:
		return http.StatusUnauthorized
	case codeForbidden:
		return http.StatusForbidden
	case codeNotFound:
		return http.StatusNotFound
	case codeIdempotencyConflict, codeStaleRevision, codeAlreadyClaimed,
		codeLeaseExpired, codeStaleClaimToken, codeTaskNotReviewable:
		return http.StatusConflict
	case codeSourceUnavailable:
		return http.StatusServiceUnavailable
	case codeRateLimited:
		return http.StatusTooManyRequests
	default:
		return http.StatusInternalServerError
	}
}

// errorRecorder is implemented by the per-request metrics response writer.
type errorRecorder interface {
	recordAPIError(code string)
	recordClaimConflict()
}

// writeError writes the envelope with the HTTP status of the code.
func writeError(w http.ResponseWriter, code, message string, details map[string]any) {
	if recorder, ok := w.(errorRecorder); ok {
		recorder.recordAPIError(code)
		if code == codeAlreadyClaimed {
			recorder.recordClaimConflict()
		}
	}
	writeJSON(w, statusForCode(code), apiError{Code: code, Message: message, Details: details})
}

// writeJSON writes a JSON response without a trailing newline. The deployment
// probes compare liveness bodies byte for byte.
func writeJSON(w http.ResponseWriter, status int, body any) {
	payload, err := json.Marshal(body)
	if err != nil {
		// The envelope itself failed to encode; fall back to a static body.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"code":"internal_error","message":"encode the response"}`))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(payload)
}

// invalidRequest writes invalid_request with optional details.
func invalidRequest(w http.ResponseWriter, message string, details map[string]any) {
	writeError(w, codeInvalidRequest, message, details)
}

// internalError writes a redacted transport error.
func internalError(w http.ResponseWriter) {
	writeError(w, codeInternalError, "the request could not be completed", nil)
}
