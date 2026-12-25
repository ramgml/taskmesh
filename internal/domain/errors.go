package domain

import (
	"errors"
	"fmt"
)

// ErrorCode is a stable machine-readable error code exposed by the REST API
// and by MCP tool results.
type ErrorCode string

// Stable error codes from SPEC §20. The set is closed: transports MUST NOT
// invent additional codes for domain failures.
const (
	CodeNotFound              ErrorCode = "not_found"
	CodeForbidden             ErrorCode = "forbidden"
	CodeProjectForbidden      ErrorCode = "project_forbidden"
	CodeCapabilityMismatch    ErrorCode = "capability_mismatch"
	CodeManagedExecutionReq   ErrorCode = "managed_execution_required"
	CodeAssignmentRestricted  ErrorCode = "assignment_restricted"
	CodeIntegrationCommitReq  ErrorCode = "integration_commit_required"
	CodeGitRemoteForbidden    ErrorCode = "git_remote_forbidden"
	CodeGitResultRequired     ErrorCode = "git_result_required"
	CodeGitRefConflict        ErrorCode = "git_ref_conflict"
	CodeGitHeadMismatch       ErrorCode = "git_head_mismatch"
	CodeGitBaseNotAncestor    ErrorCode = "git_base_not_ancestor"
	CodeGitBaseMismatch       ErrorCode = "git_base_mismatch"
	CodeDependenciesUnsat     ErrorCode = "dependencies_unsatisfied"
	CodeDependencyCycle       ErrorCode = "dependency_cycle"
	CodeWorkspaceRequired     ErrorCode = "workspace_required"
	CodeWorkspaceBusy         ErrorCode = "workspace_busy"
	CodeResourceBusy          ErrorCode = "resource_busy"
	CodeTaskNotClaimable      ErrorCode = "task_not_claimable"
	CodeInvalidState          ErrorCode = "invalid_state"
	CodeAttemptsExhausted     ErrorCode = "attempts_exhausted"
	CodeNoActiveRun           ErrorCode = "no_active_run"
	CodeLeaseLost             ErrorCode = "lease_lost"
	CodeStaleFencingToken     ErrorCode = "stale_fencing_token"
	CodeIdempotencyConflict   ErrorCode = "idempotency_conflict"
	CodeRevisionConflict      ErrorCode = "revision_conflict"
	CodeArtifactTooLarge      ErrorCode = "artifact_too_large"
	CodeArtifactChecksum      ErrorCode = "artifact_checksum_mismatch"
	CodeArtifactNotFinalized  ErrorCode = "artifact_not_finalized"
	CodePayloadTooLarge       ErrorCode = "payload_too_large"
	CodeRateLimited           ErrorCode = "rate_limited"
	CodeInvalidRequest        ErrorCode = "invalid_request"
	CodeInternal              ErrorCode = "internal_error"
	CodeDependencyUnresolved  ErrorCode = "dependency_unresolved"
	CodeCommentsLimitReached  ErrorCode = "comments_limit_reached"
	CodeManagedOnlyDiagnostic ErrorCode = "managed_execution_required"
)

// AllErrorCodes returns every stable error code.
func AllErrorCodes() []ErrorCode {
	return []ErrorCode{
		CodeNotFound,
		CodeForbidden,
		CodeProjectForbidden,
		CodeCapabilityMismatch,
		CodeManagedExecutionReq,
		CodeAssignmentRestricted,
		CodeIntegrationCommitReq,
		CodeGitRemoteForbidden,
		CodeGitResultRequired,
		CodeGitRefConflict,
		CodeGitHeadMismatch,
		CodeGitBaseNotAncestor,
		CodeGitBaseMismatch,
		CodeDependenciesUnsat,
		CodeDependencyCycle,
		CodeWorkspaceRequired,
		CodeWorkspaceBusy,
		CodeResourceBusy,
		CodeTaskNotClaimable,
		CodeInvalidState,
		CodeAttemptsExhausted,
		CodeNoActiveRun,
		CodeLeaseLost,
		CodeStaleFencingToken,
		CodeIdempotencyConflict,
		CodeRevisionConflict,
		CodeArtifactTooLarge,
		CodeArtifactChecksum,
		CodeArtifactNotFinalized,
		CodePayloadTooLarge,
		CodeRateLimited,
		CodeInvalidRequest,
		CodeInternal,
		CodeCommentsLimitReached,
	}
}

// Error is a domain error carrying a stable code, a human readable message
// and optional structured details.
type Error struct {
	Code    ErrorCode       `json:"code"`
	Message string          `json:"message"`
	Details map[string]any  `json:"details,omitempty"`
	cause   error           `json:"-"`
	wrapped []ErrorCodeWrap `json:"-"`
}

// ErrorCodeWrap is unused externally; it exists to keep the wrapped chain
// small and comparable.
type ErrorCodeWrap struct{}

// Error implements the error interface.
func (e *Error) Error() string {
	if e == nil {
		return "<nil>"
	}
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// Unwrap exposes the wrapped cause, if any.
func (e *Error) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.cause
}

// WithDetail attaches a structured detail to the error.
func (e *Error) WithDetail(key string, value any) *Error {
	if e == nil {
		return nil
	}
	if e.Details == nil {
		e.Details = map[string]any{}
	}
	e.Details[key] = value
	return e
}

// NewError builds a domain error with the given code and message.
func NewError(code ErrorCode, format string, args ...any) *Error {
	return &Error{Code: code, Message: fmt.Sprintf(format, args...)}
}

// WrapError builds a domain error that wraps an underlying cause.
func WrapError(code ErrorCode, cause error, format string, args ...any) *Error {
	err := NewError(code, format, args...)
	err.cause = cause
	return err
}

// AsError extracts a domain error from an error chain.
func AsError(err error) (*Error, bool) {
	var domErr *Error
	if errors.As(err, &domErr) {
		return domErr, true
	}
	return nil, false
}

// CodeOf returns the stable error code of err, or CodeInternal when err is
// not a domain error.
func CodeOf(err error) ErrorCode {
	if err == nil {
		return ""
	}
	if domErr, ok := AsError(err); ok {
		return domErr.Code
	}
	return CodeInternal
}

// Sentinel errors used by internal helpers. Transports MUST NOT expose them
// directly; use the stable codes instead.
var (
	ErrNotFound           = NewError(CodeNotFound, "resource not found")
	ErrForbidden          = NewError(CodeForbidden, "operation forbidden")
	ErrInvalidState       = NewError(CodeInvalidState, "invalid state")
	ErrInvalidRequest     = NewError(CodeInvalidRequest, "invalid request")
	ErrLeaseLost          = NewError(CodeLeaseLost, "lease lost")
	ErrStaleFencingToken  = NewError(CodeStaleFencingToken, "stale fencing token")
	ErrNoActiveRun        = NewError(CodeNoActiveRun, "no active run")
	ErrRevisionConflict   = NewError(CodeRevisionConflict, "revision conflict")
	ErrIdempotencyConflic = NewError(CodeIdempotencyConflict, "idempotency conflict")
	// ErrProjectForbidden is returned when an identity may not access a project.
	ErrProjectForbidden = NewError(CodeProjectForbidden, "project is not accessible")
)

// DetailOf returns a structured detail of an error.
//
// The helper lets a transport layer read the machine readable reason of a
// failure without parsing the message.
func DetailOf(err error, key string) (any, bool) {
	domErr, ok := AsError(err)
	if !ok || domErr.Details == nil {
		return nil, false
	}
	value, ok := domErr.Details[key]
	return value, ok
}
