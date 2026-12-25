// Package httpapi implements the REST transport of TaskMesh.
//
// The handlers are thin: they decode the request, call the application
// service and map the domain error to the HTTP status code. Every rule of
// the domain lives in the service layer (SPEC §20).
package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
)

// errorResponse is the body of a failed request.
type errorResponse struct {
	// Code is the stable machine readable error code.
	Code string `json:"code"`
	// Message explains the failure.
	Message string `json:"message"`
	// Details carries the structured context of the failure.
	Details map[string]any `json:"details,omitempty"`
}

// writeJSON writes a JSON response.
func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	if body == nil {
		return
	}
	encoder := json.NewEncoder(w)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(body); err != nil {
		// The response is already started, so the failure can only be
		// reported in the log of the server.
		return
	}
}

// writeError maps a domain error to an HTTP response.
//
// The mapping is stable: the same code always produces the same status, so
// a client can react to the code and not to the message.
func writeError(w http.ResponseWriter, err error) {
	if err == nil {
		writeJSON(w, http.StatusInternalServerError, errorResponse{
			Code:    string(domain.CodeInternal),
			Message: "unknown error",
		})
		return
	}

	domErr, ok := domain.AsError(err)
	if !ok {
		writeJSON(w, http.StatusInternalServerError, errorResponse{
			Code:    string(domain.CodeInternal),
			Message: err.Error(),
		})
		return
	}

	writeJSON(w, statusOf(domErr.Code), errorResponse{
		Code:    string(domErr.Code),
		Message: domErr.Message,
		Details: domErr.Details,
	})
}

// statusOf returns the HTTP status of a domain error code.
func statusOf(code domain.ErrorCode) int {
	switch code {
	case domain.CodeInvalidRequest:
		return http.StatusBadRequest
	case domain.CodeNotFound:
		return http.StatusNotFound
	case domain.CodeForbidden, domain.CodeProjectForbidden,
		domain.CodeCapabilityMismatch:
		return http.StatusForbidden
	case domain.CodePayloadTooLarge, domain.CodeArtifactTooLarge:
		return http.StatusRequestEntityTooLarge
	case domain.CodeRateLimited:
		return http.StatusTooManyRequests
	case domain.CodeInternal:
		return http.StatusInternalServerError
	case domain.CodeManagedExecutionReq, domain.CodeAssignmentRestricted,
		domain.CodeIntegrationCommitReq, domain.CodeGitRemoteForbidden,
		domain.CodeGitResultRequired, domain.CodeGitRefConflict,
		domain.CodeGitHeadMismatch, domain.CodeGitBaseNotAncestor,
		domain.CodeGitBaseMismatch, domain.CodeDependenciesUnsat,
		domain.CodeDependencyCycle, domain.CodeWorkspaceRequired,
		domain.CodeWorkspaceBusy, domain.CodeResourceBusy,
		domain.CodeTaskNotClaimable, domain.CodeInvalidState,
		domain.CodeAttemptsExhausted, domain.CodeNoActiveRun,
		domain.CodeLeaseLost, domain.CodeStaleFencingToken,
		domain.CodeIdempotencyConflict, domain.CodeRevisionConflict,
		domain.CodeCommentsLimitReached,
		domain.CodeArtifactChecksum, domain.CodeArtifactNotFinalized,
		domain.CodeDependencyUnresolved:
		return http.StatusConflict
	default:
		return http.StatusInternalServerError
	}
}

// decodeJSON decodes the body of a request.
//
// An unknown field is rejected, so a typo in a request never silently
// changes the meaning of a command.
func decodeJSON(r *http.Request, target any) error {
	return decodeJSONLimit(r, target, maxBodyBytes)
}

// decodeJSONLimit decodes the body of a request with an explicit limit.
func decodeJSONLimit(r *http.Request, target any, limit int64) error {
	if r.Body == nil {
		return domain.NewError(domain.CodeInvalidRequest, "the request body is required")
	}
	if limit <= 0 {
		limit = maxBodyBytes
	}
	decoder := json.NewDecoder(io.LimitReader(r.Body, limit))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(target); err != nil {
		if errors.Is(err, io.EOF) {
			return domain.NewError(domain.CodeInvalidRequest, "the request body is required")
		}
		return domain.NewError(domain.CodeInvalidRequest, "the request body is invalid: %s", err)
	}
	return nil
}

// maxBodyBytes bounds the JSON body of a request.
const maxBodyBytes = 4 * 1024 * 1024

// requestKey returns the idempotency key of a request.
//
// The key can be sent as a header or as a field of the body. The header wins
// when both are present.
func requestKey(r *http.Request, bodyKey string) domain.RequestKey {
	if header := strings.TrimSpace(r.Header.Get("X-Request-Key")); header != "" {
		return domain.RequestKey(header)
	}
	if bodyKey != "" {
		return domain.RequestKey(bodyKey)
	}
	return ""
}

// pathID returns the identifier of a path parameter.
func pathID(r *http.Request, name string) (string, error) {
	value := strings.TrimSpace(r.PathValue(name))
	if value == "" {
		return "", domain.NewError(domain.CodeInvalidRequest,
			"the path parameter %q is required", name)
	}
	return value, nil
}

// queryInt returns an integer query parameter.
func queryInt(r *http.Request, name string, fallback int) int {
	value := strings.TrimSpace(r.URL.Query().Get(name))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(value)
	if err != nil {
		return fallback
	}
	return parsed
}

// queryInt64 returns an int64 query parameter.
func queryInt64(r *http.Request, name string, fallback int64) int64 {
	value := strings.TrimSpace(r.URL.Query().Get(name))
	if value == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(value, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

// principalFrom returns the authenticated identity of a request.
func principalFrom(principal *auth.Principal) (*auth.Principal, error) {
	if principal == nil {
		return nil, domain.NewError(domain.CodeForbidden, "the request is not authenticated")
	}
	return principal, nil
}

// requireScope checks the scope of the identity.
func requireScope(principal *auth.Principal, scope domain.Scope) error {
	if principal == nil {
		return domain.NewError(domain.CodeForbidden, "the request is not authenticated")
	}
	return principal.RequireScope(scope)
}

// stringSlice splits a comma separated list.
func stringSlice(value string) []string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

// scopeSlice converts a list of scopes.
func scopeSlice(values []string) []domain.Scope {
	out := make([]domain.Scope, 0, len(values))
	for _, value := range values {
		out = append(out, domain.Scope(value))
	}
	return out
}

// executionPolicySlice converts a list of execution policies.
func executionPolicySlice(values []string) []domain.ExecutionPolicy {
	out := make([]domain.ExecutionPolicy, 0, len(values))
	for _, value := range values {
		out = append(out, domain.ExecutionPolicy(value))
	}
	return out
}

// capabilitySlice converts a list of capabilities.
func capabilitySlice(values []string) []domain.Capability {
	out := make([]domain.Capability, 0, len(values))
	for _, value := range values {
		out = append(out, domain.Capability(value))
	}
	return out
}

// errorf builds a domain error.
func errorf(code domain.ErrorCode, format string, args ...any) error {
	return domain.NewError(code, format, args...)
}

// describe renders a value for the logs.
func describe(value any) string {
	return fmt.Sprintf("%v", value)
}
