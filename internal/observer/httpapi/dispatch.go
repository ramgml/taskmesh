package httpapi

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/dispatch"
)

// maximumFreeTextLength bounds the free text fields of the claim lifecycle
// (reason and note). Secrets never belong in them.
const maximumFreeTextLength = 1024

// maximumResultRefLength bounds the expected result_ref in bytes. Git
// refnames are limited to a few hundred bytes; a longer value is not a
// canonical ref.
const maximumResultRefLength = 256

// commitPattern is the canonical full SHA form of observer Git metadata: 40
// lowercase hex characters without abbreviations.
var commitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

// DispatchAPI is the dispatch claim lifecycle surface of the observer API.
type DispatchAPI interface {
	Claim(ctx context.Context, req dispatch.ClaimRequest) (dispatch.Claim, error)
	ByEvent(ctx context.Context, consumerID string, eventID uuid.UUID) (dispatch.Claim, error)
	Heartbeat(ctx context.Context, req dispatch.HeartbeatRequest) (dispatch.HeartbeatResponse, error)
	Release(ctx context.Context, req dispatch.ReleaseRequest) (dispatch.State, error)
	Complete(ctx context.Context, req dispatch.CompleteRequest) (dispatch.State, error)
}

type claimExpectedBody struct {
	RunTaskRevision *int64  `json:"run_task_revision"`
	RunID           *string `json:"run_id"`
	BaseCommit      *string `json:"base_commit"`
	HeadCommit      *string `json:"head_commit"`
	ResultRef       *string `json:"result_ref"`
}

type claimBody struct {
	RequestKey string             `json:"request_key"`
	DeliveryID *string            `json:"delivery_id"`
	EventID    *string            `json:"event_id"`
	Expected   *claimExpectedBody `json:"expected"`
}

type heartbeatBody struct {
	RequestKey string `json:"request_key"`
	ClaimToken *int64 `json:"claim_token"`
}

type releaseBody struct {
	RequestKey string  `json:"request_key"`
	ClaimToken *int64  `json:"claim_token"`
	Reason     *string `json:"reason"`
}

type completeBody struct {
	RequestKey string  `json:"request_key"`
	ClaimToken *int64  `json:"claim_token"`
	Note       *string `json:"note"`
}

var dispatchQueryParams = map[string]bool{"event_id": true}

// Claim handles POST /v1/observer/dispatches/claim (API-018/API-019). It only
// parses the request and maps errors; the dispatch service owns the state
// machine.
func (h *handler) claim(w http.ResponseWriter, r *http.Request, consumer auth.Consumer) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	var body claimBody
	if !h.decodeStrictBody(w, r, &body) {
		return
	}
	request, ok := buildClaimRequest(w, consumer, body)
	if !ok {
		return
	}
	if h.opts.Dispatches == nil {
		internalError(w)
		return
	}

	claim, err := h.opts.Dispatches.Claim(r.Context(), request)
	if err != nil {
		writeDispatchError(w, err)
		return
	}
	if h.opts.Logger != nil {
		h.opts.Logger.Debug("observer api claim",
			"consumer_id", consumer.ID,
			"claim_id", claim.ClaimID,
			"event_id", claim.EventID,
			"status", claim.Status)
	}
	writeJSON(w, http.StatusOK, claim)
}

func buildClaimRequest(w http.ResponseWriter, consumer auth.Consumer, body claimBody) (dispatch.ClaimRequest, bool) {
	if body.RequestKey == "" {
		invalidRequest(w, "request_key is required", map[string]any{"field": "request_key"})
		return dispatch.ClaimRequest{}, false
	}
	if len(body.RequestKey) > maximumRequestKeyLength {
		invalidRequest(w, "request_key is too long", map[string]any{"field": "request_key"})
		return dispatch.ClaimRequest{}, false
	}
	if (body.DeliveryID == nil) == (body.EventID == nil) {
		invalidRequest(w, "exactly one of delivery_id and event_id is required", nil)
		return dispatch.ClaimRequest{}, false
	}

	request := dispatch.ClaimRequest{
		ConsumerID:  consumer.ID,
		Allowlist:   consumer.ProjectAllowlist,
		RequestKey:  body.RequestKey,
		Fingerprint: claimFingerprint(body),
	}
	if body.DeliveryID != nil {
		deliveryID := strings.TrimSpace(*body.DeliveryID)
		if deliveryID == "" || len(deliveryID) > 256 {
			invalidRequest(w, "delivery_id is invalid", map[string]any{"field": "delivery_id"})
			return dispatch.ClaimRequest{}, false
		}
		request.DeliveryID = &deliveryID
	}
	if body.EventID != nil {
		eventID, err := uuid.Parse(strings.TrimSpace(*body.EventID))
		if err != nil {
			invalidRequest(w, "event_id must be a UUID", map[string]any{"field": "event_id"})
			return dispatch.ClaimRequest{}, false
		}
		request.EventID = &eventID
	}
	if body.Expected == nil {
		invalidRequest(w, "expected is required",
			map[string]any{"field": "expected", "reason": "required"})
		return dispatch.ClaimRequest{}, false
	}
	expected, ok := buildExpected(w, body.Expected)
	if !ok {
		return dispatch.ClaimRequest{}, false
	}
	request.Expected = &expected
	return request, true
}

func buildExpected(w http.ResponseWriter, body *claimExpectedBody) (dispatch.Expected, bool) {
	required := []struct {
		field   string
		present bool
	}{
		{"run_task_revision", body.RunTaskRevision != nil},
		{"run_id", body.RunID != nil},
		{"base_commit", body.BaseCommit != nil},
		{"head_commit", body.HeadCommit != nil},
		{"result_ref", body.ResultRef != nil},
	}
	for _, field := range required {
		if !field.present {
			invalidRequest(w, "expected."+field.field+" is required",
				map[string]any{"field": "expected." + field.field, "reason": "required"})
			return dispatch.Expected{}, false
		}
	}
	if *body.RunTaskRevision < 0 {
		invalidRequest(w, "expected.run_task_revision must not be negative",
			map[string]any{"field": "expected.run_task_revision"})
		return dispatch.Expected{}, false
	}
	runID, err := uuid.Parse(strings.TrimSpace(*body.RunID))
	if err != nil {
		invalidRequest(w, "expected.run_id must be a UUID", map[string]any{"field": "expected.run_id"})
		return dispatch.Expected{}, false
	}
	if !commitPattern.MatchString(*body.BaseCommit) {
		invalidRequest(w, "expected.base_commit must be a full 40-hex lowercase SHA",
			map[string]any{"field": "expected.base_commit"})
		return dispatch.Expected{}, false
	}
	if !commitPattern.MatchString(*body.HeadCommit) {
		invalidRequest(w, "expected.head_commit must be a full 40-hex lowercase SHA",
			map[string]any{"field": "expected.head_commit"})
		return dispatch.Expected{}, false
	}
	if len(*body.ResultRef) == 0 || len(*body.ResultRef) > maximumResultRefLength {
		invalidRequest(w, "expected.result_ref must be a non-empty string of at most 256 bytes",
			map[string]any{"field": "expected.result_ref"})
		return dispatch.Expected{}, false
	}
	return dispatch.Expected{
		RunTaskRevision: *body.RunTaskRevision,
		RunID:           runID,
		BaseCommit:      *body.BaseCommit,
		HeadCommit:      *body.HeadCommit,
		ResultRef:       *body.ResultRef,
	}, true
}

// dispatches handles GET /v1/observer/dispatches?event_id=... (API-022a).
func (h *handler) dispatches(w http.ResponseWriter, r *http.Request, consumer auth.Consumer) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	values := r.URL.Query()
	if details, ok := checkQuery(values, dispatchQueryParams); !ok {
		invalidRequest(w, "the query contains an unknown or duplicated parameter", details)
		return
	}
	raw := values.Get("event_id")
	if raw == "" {
		invalidRequest(w, "event_id is required", map[string]any{"field": "event_id"})
		return
	}
	eventID, err := uuid.Parse(raw)
	if err != nil {
		invalidRequest(w, "event_id must be a UUID", map[string]any{"field": "event_id"})
		return
	}
	if h.opts.Dispatches == nil {
		internalError(w)
		return
	}

	claim, err := h.opts.Dispatches.ByEvent(r.Context(), consumer.ID, eventID)
	if err != nil {
		writeDispatchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, claim)
}

// heartbeat handles POST /v1/observer/dispatches/{id}/heartbeat
// (API-023/API-024).
func (h *handler) heartbeat(w http.ResponseWriter, r *http.Request, consumer auth.Consumer) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	claimID, ok := claimIDFromPath(w, r)
	if !ok {
		return
	}
	var body heartbeatBody
	if !h.decodeStrictBody(w, r, &body) {
		return
	}
	if body.RequestKey == "" {
		invalidRequest(w, "request_key is required", map[string]any{"field": "request_key"})
		return
	}
	if len(body.RequestKey) > maximumRequestKeyLength {
		invalidRequest(w, "request_key is too long", map[string]any{"field": "request_key"})
		return
	}
	if body.ClaimToken == nil || *body.ClaimToken < 1 {
		invalidRequest(w, "claim_token must be a positive integer", map[string]any{"field": "claim_token"})
		return
	}
	if h.opts.Dispatches == nil {
		internalError(w)
		return
	}

	response, err := h.opts.Dispatches.Heartbeat(r.Context(), dispatch.HeartbeatRequest{
		ConsumerID:  consumer.ID,
		ClaimID:     claimID,
		RequestKey:  body.RequestKey,
		Fingerprint: heartbeatFingerprint(claimID, body.RequestKey, *body.ClaimToken),
		ClaimToken:  *body.ClaimToken,
	})
	if err != nil {
		writeDispatchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response)
}

// release handles POST /v1/observer/dispatches/{id}/release
// (API-025/API-026).
func (h *handler) release(w http.ResponseWriter, r *http.Request, consumer auth.Consumer) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	claimID, ok := claimIDFromPath(w, r)
	if !ok {
		return
	}
	var body releaseBody
	if !h.decodeStrictBody(w, r, &body) {
		return
	}
	if body.RequestKey == "" {
		invalidRequest(w, "request_key is required", map[string]any{"field": "request_key"})
		return
	}
	if len(body.RequestKey) > maximumRequestKeyLength {
		invalidRequest(w, "request_key is too long", map[string]any{"field": "request_key"})
		return
	}
	if body.ClaimToken == nil || *body.ClaimToken < 1 {
		invalidRequest(w, "claim_token must be a positive integer", map[string]any{"field": "claim_token"})
		return
	}
	reason := ""
	if body.Reason != nil {
		reason = *body.Reason
	}
	if len(reason) > maximumFreeTextLength {
		invalidRequest(w, "reason is too long", map[string]any{"field": "reason"})
		return
	}
	if h.opts.Dispatches == nil {
		internalError(w)
		return
	}

	state, err := h.opts.Dispatches.Release(r.Context(), dispatch.ReleaseRequest{
		ConsumerID:  consumer.ID,
		ClaimID:     claimID,
		RequestKey:  body.RequestKey,
		Fingerprint: releaseFingerprint(claimID, body.RequestKey, *body.ClaimToken, reason),
		ClaimToken:  *body.ClaimToken,
		Reason:      reason,
	})
	if err != nil {
		writeDispatchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

// complete handles POST /v1/observer/dispatches/{id}/complete
// (API-027/API-028).
func (h *handler) complete(w http.ResponseWriter, r *http.Request, consumer auth.Consumer) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	claimID, ok := claimIDFromPath(w, r)
	if !ok {
		return
	}
	var body completeBody
	if !h.decodeStrictBody(w, r, &body) {
		return
	}
	if body.RequestKey == "" {
		invalidRequest(w, "request_key is required", map[string]any{"field": "request_key"})
		return
	}
	if len(body.RequestKey) > maximumRequestKeyLength {
		invalidRequest(w, "request_key is too long", map[string]any{"field": "request_key"})
		return
	}
	if body.ClaimToken == nil || *body.ClaimToken < 1 {
		invalidRequest(w, "claim_token must be a positive integer", map[string]any{"field": "claim_token"})
		return
	}
	note := ""
	if body.Note != nil {
		note = *body.Note
	}
	if len(note) > maximumFreeTextLength {
		invalidRequest(w, "note is too long", map[string]any{"field": "note"})
		return
	}
	if h.opts.Dispatches == nil {
		internalError(w)
		return
	}

	state, err := h.opts.Dispatches.Complete(r.Context(), dispatch.CompleteRequest{
		ConsumerID:  consumer.ID,
		ClaimID:     claimID,
		RequestKey:  body.RequestKey,
		Fingerprint: completeFingerprint(claimID, body.RequestKey, *body.ClaimToken, note),
		ClaimToken:  *body.ClaimToken,
		Note:        note,
	})
	if err != nil {
		writeDispatchError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, state)
}

func claimIDFromPath(w http.ResponseWriter, r *http.Request) (string, bool) {
	claimID := r.PathValue("id")
	if claimID == "" || len(claimID) > 256 {
		writeError(w, codeNotFound, "the dispatch claim does not exist", nil)
		return "", false
	}
	return claimID, true
}

// writeDispatchError maps the dispatch domain errors to the observer API error
// codes and HTTP statuses (API-006, API-007). Messages never carry a DSN, SQL,
// a stack trace or a token value.
func writeDispatchError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, dispatch.ErrNotFound):
		writeError(w, codeNotFound, "the dispatch claim does not exist", nil)
	case errors.Is(err, dispatch.ErrForbidden):
		writeError(w, codeForbidden, "the dispatch claim is not accessible to the consumer", nil)
	case errors.Is(err, dispatch.ErrIdempotencyConflict):
		writeError(w, codeIdempotencyConflict,
			"request_key was already used with a different request", nil)
	case errors.Is(err, dispatch.ErrStaleRevision):
		writeError(w, codeStaleRevision,
			"the expected result does not match the live reviewed run", nil)
	case errors.Is(err, dispatch.ErrAlreadyClaimed):
		writeError(w, codeAlreadyClaimed, "the result already has an active claim", nil)
	case errors.Is(err, dispatch.ErrLeaseExpired):
		writeError(w, codeLeaseExpired, "the claim lease has expired", nil)
	case errors.Is(err, dispatch.ErrStaleClaimToken):
		writeError(w, codeStaleClaimToken, "the claim token is stale", nil)
	case errors.Is(err, dispatch.ErrTaskNotReviewable):
		var refusal dispatch.TaskNotReviewableError
		if errors.As(err, &refusal) && refusal.Reason != "" {
			writeError(w, codeTaskNotReviewable, "the task is not reviewable",
				map[string]any{"reason": refusal.Reason})
			return
		}
		writeError(w, codeTaskNotReviewable, "the task is not reviewable", nil)
	case errors.Is(err, dispatch.ErrSourceUnavailable):
		writeError(w, codeSourceUnavailable, "the live task snapshot is unavailable", nil)
	default:
		internalError(w)
	}
}

// Canonical fingerprints of the dispatch requests for observer_idempotency
// (STORE-015). They cover every body field of the operation; the same key with
// a different payload is idempotency_conflict.

func claimFingerprint(body claimBody) string {
	delivery, event := "", ""
	if body.DeliveryID != nil {
		delivery = *body.DeliveryID
	}
	if body.EventID != nil {
		event = *body.EventID
	}
	expected := ""
	if body.Expected != nil {
		expected = fmt.Sprintf("%d|%s|%s|%s|%s",
			valueOrZero(body.Expected.RunTaskRevision),
			valueOrEmpty(body.Expected.RunID),
			valueOrEmpty(body.Expected.BaseCommit),
			valueOrEmpty(body.Expected.HeadCommit),
			valueOrEmpty(body.Expected.ResultRef))
	}
	return sha256Hex("claim|" + body.RequestKey + "|" + delivery + "|" + event + "|" + expected)
}

func heartbeatFingerprint(claimID, requestKey string, token int64) string {
	return sha256Hex(fmt.Sprintf("heartbeat|%s|%s|%d", claimID, requestKey, token))
}

func releaseFingerprint(claimID, requestKey string, token int64, reason string) string {
	return sha256Hex(fmt.Sprintf("release|%s|%s|%d|%s", claimID, requestKey, token, reason))
}

func completeFingerprint(claimID, requestKey string, token int64, note string) string {
	return sha256Hex(fmt.Sprintf("complete|%s|%s|%d|%s", claimID, requestKey, token, note))
}

func sha256Hex(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}

func valueOrZero(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func valueOrEmpty(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}
