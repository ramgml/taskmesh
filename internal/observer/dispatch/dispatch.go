// Package dispatch implements the review dispatch claim lifecycle
// (OBS-IMP-007, API-018…API-029, STORE-005/012/013/014/016/017).
//
// The HTTP layer only parses requests and maps errors; this package owns the
// lease policy, and the backend owns the transactional state machine. A
// dispatch claim coordinates local review attempts only: it never grants a
// TaskMesh review, never mutates TaskMesh and never ack'ed a delivery.
package dispatch

import (
	"context"
	"errors"
	"time"

	"github.com/google/uuid"
)

// DefaultTTL is the default lease of a dispatch claim (STORE-017).
const DefaultTTL = 30 * time.Minute

// MaxLease is the absolute upper bound of a claim lease from created_at
// (STORE-017). A heartbeat extends the lease but never past this point.
const MaxLease = 2 * time.Hour

// Domain errors of the dispatch lifecycle. The HTTP layer maps them to the
// observer API error codes of API-006.
var (
	// ErrNotFound reports an unknown claim, an unknown delivery/event, or a
	// claim of another consumer. Existence is never revealed.
	ErrNotFound = errors.New("dispatch: not found")
	// ErrForbidden reports a project outside the consumer allowlist or a
	// claim by event without an enabled subscription.
	ErrForbidden = errors.New("dispatch: forbidden")
	// ErrIdempotencyConflict reports a request_key reused with a different
	// fingerprint (STORE-015).
	ErrIdempotencyConflict = errors.New("dispatch: idempotency key conflict")
	// ErrStaleRevision reports that only `expected` disagrees with the live
	// canonical run; the event itself stays actionable.
	ErrStaleRevision = errors.New("dispatch: expected result is stale")
	// ErrAlreadyClaimed reports an existing active claim of the result_key
	// (STORE-012).
	ErrAlreadyClaimed = errors.New("dispatch: result is already claimed")
	// ErrLeaseExpired reports a claim whose lease has expired. An expired
	// claim is never restored by a heartbeat (REC-003, STORE-014).
	ErrLeaseExpired = errors.New("dispatch: lease expired")
	// ErrStaleClaimToken reports a claim_token that is not the current token
	// of the claim (STORE-013).
	ErrStaleClaimToken = errors.New("dispatch: stale claim token")
	// ErrTaskNotReviewable reports a non review_ready event, a superseded
	// event/delivery, or an event that no longer matches the live TaskMesh
	// snapshot (API-019).
	ErrTaskNotReviewable = errors.New("dispatch: task is not reviewable")
	// ErrSourceUnavailable reports that the live TaskMesh snapshot cannot be
	// read; the claim fails closed (API-019, REC-008).
	ErrSourceUnavailable = errors.New("dispatch: live snapshot unavailable")
)

// TaskNotReviewableError narrows ErrTaskNotReviewable with a machine-readable
// reason. The reason is reported in the `details` object of the API error
// envelope; no new API error code is introduced.
type TaskNotReviewableError struct {
	// Reason is a stable identifier such as
	// "reviewed_run_has_no_git_result".
	Reason string
}

func (e TaskNotReviewableError) Error() string {
	return "dispatch: task is not reviewable: " + e.Reason
}

// Unwrap makes errors.Is(err, ErrTaskNotReviewable) match.
func (e TaskNotReviewableError) Unwrap() error { return ErrTaskNotReviewable }

// Expected is the expected result of API-018. The HTTP contract requires all
// five fields. A mismatch with the live canonical reviewed run is
// `stale_revision` and never supersedes the event.
type Expected struct {
	RunTaskRevision int64
	RunID           uuid.UUID
	BaseCommit      string
	HeadCommit      string
	ResultRef       string
}

// ClaimRequest is one POST /v1/observer/dispatches/claim request.
type ClaimRequest struct {
	ConsumerID string
	Allowlist  []uuid.UUID
	// RequestKey is the idempotency key of consumer_id + "claim".
	RequestKey string
	// Fingerprint is the canonical SHA-256 fingerprint of the request.
	Fingerprint string
	// DeliveryID is set for a claim by delivery; EventID for a claim by
	// event. Exactly one is set by the HTTP layer.
	DeliveryID *string
	EventID    *uuid.UUID
	// Expected is the result the client expects; the HTTP layer requires all
	// five fields (API-018).
	Expected *Expected
	// TTL is filled by Service from the configuration.
	TTL time.Duration
}

// Claim is the dispatch claim response of API-020/API-022a.
type Claim struct {
	ClaimID         string    `json:"claim_id"`
	DeliveryID      *string   `json:"delivery_id"`
	EventID         uuid.UUID `json:"event_id"`
	ConsumerID      string    `json:"consumer_id"`
	Status          string    `json:"status"`
	LeaseExpiresAt  time.Time `json:"lease_expires_at"`
	ClaimToken      int64     `json:"claim_token"`
	TaskID          uuid.UUID `json:"task_id"`
	RunID           uuid.UUID `json:"run_id"`
	ReviewedRunID   uuid.UUID `json:"reviewed_run_id"`
	RunTaskRevision int64     `json:"run_task_revision"`
	// CurrentTaskRevision is the task lifecycle version observed at
	// claim time (advisory only; never compared with the run content
	// token). CurrentContentRevision is the task content identity at
	// the same moment.
	CurrentTaskRevision    *int64 `json:"current_task_revision"`
	CurrentContentRevision *int64 `json:"current_content_revision,omitempty"`
	HeadCommit             string `json:"head_commit"`
}

// HeartbeatRequest is one POST /v1/observer/dispatches/{id}/heartbeat request.
type HeartbeatRequest struct {
	ConsumerID  string
	ClaimID     string
	RequestKey  string
	Fingerprint string
	ClaimToken  int64
	TTL         time.Duration
}

// HeartbeatResponse is the API-024 response.
type HeartbeatResponse struct {
	ClaimID        string    `json:"claim_id"`
	Status         string    `json:"status"`
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
	ClaimToken     int64     `json:"claim_token"`
}

// ReleaseRequest is one POST /v1/observer/dispatches/{id}/release request.
type ReleaseRequest struct {
	ConsumerID  string
	ClaimID     string
	RequestKey  string
	Fingerprint string
	ClaimToken  int64
	Reason      string
	TTL         time.Duration
}

// CompleteRequest is one POST /v1/observer/dispatches/{id}/complete request.
type CompleteRequest struct {
	ConsumerID  string
	ClaimID     string
	RequestKey  string
	Fingerprint string
	ClaimToken  int64
	Note        string
	TTL         time.Duration
}

// State is the API-026/API-028 response after release or complete.
type State struct {
	ClaimID string `json:"claim_id"`
	Status  string `json:"status"`
}

// Backend is the transactional claim store. The implementation owns the one
// consistent read-only live check and the observer-side state change.
type Backend interface {
	Claim(ctx context.Context, req ClaimRequest) (Claim, error)
	ByEvent(ctx context.Context, consumerID string, eventID uuid.UUID) (Claim, error)
	Heartbeat(ctx context.Context, req HeartbeatRequest) (HeartbeatResponse, error)
	Release(ctx context.Context, req ReleaseRequest) (State, error)
	Complete(ctx context.Context, req CompleteRequest) (State, error)
}

// Options configure the dispatch service.
type Options struct {
	// TTL is the claim lease. Non-positive means DefaultTTL; a value above
	// MaxLease is clamped to MaxLease. The configuration validates the range
	// before the service is built.
	TTL time.Duration
}

// Service is the dispatch claim lifecycle used by the HTTP layer.
type Service struct {
	backend Backend
	ttl     time.Duration
}

// New creates the service over a backend.
func New(backend Backend, opts Options) *Service {
	ttl := opts.TTL
	if ttl <= 0 {
		ttl = DefaultTTL
	}
	if ttl > MaxLease {
		ttl = MaxLease
	}
	return &Service{backend: backend, ttl: ttl}
}

// Claim creates an active claim of a review result (API-018/API-019).
func (s *Service) Claim(ctx context.Context, req ClaimRequest) (Claim, error) {
	req.TTL = s.ttl
	return s.backend.Claim(ctx, req)
}

// ByEvent returns the claim of the consumer by event (API-022a).
func (s *Service) ByEvent(ctx context.Context, consumerID string, eventID uuid.UUID) (Claim, error) {
	return s.backend.ByEvent(ctx, consumerID, eventID)
}

// Heartbeat extends an active claim lease (API-023/API-024).
func (s *Service) Heartbeat(ctx context.Context, req HeartbeatRequest) (HeartbeatResponse, error) {
	req.TTL = s.ttl
	return s.backend.Heartbeat(ctx, req)
}

// Release closes an active claim as released and frees the exclusivity
// (API-025/API-026).
func (s *Service) Release(ctx context.Context, req ReleaseRequest) (State, error) {
	req.TTL = s.ttl
	return s.backend.Release(ctx, req)
}

// Complete closes an active claim as completed; it is observer bookkeeping and
// does not mean task_review succeeded (API-027/API-028).
func (s *Service) Complete(ctx context.Context, req CompleteRequest) (State, error) {
	req.TTL = s.ttl
	return s.backend.Complete(ctx, req)
}
