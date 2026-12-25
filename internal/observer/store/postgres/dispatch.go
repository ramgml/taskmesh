// Dispatch claim lifecycle storage (OBS-IMP-007).
//
// The claim state machine lives in this file. The live TaskMesh check and the
// observer-side claim creation happen in one REPEATABLE READ transaction, so
// the claim confirms exactly one consistent read of the TaskMesh views
// (API-019, REC-008). The read is a plain SELECT: it takes no TaskMesh locks
// and never writes TaskMesh. An unavailable live snapshot fails closed with
// source_unavailable.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/observer/dispatch"
	"github.com/taskmesh/taskmesh/internal/observer/events"
	"github.com/taskmesh/taskmesh/internal/observer/source"
)

// claimStatusActive is the only status that owns the result_key exclusivity.
const claimStatusActive = "active"

// claimRetries bounds the retry loop for a concurrent claim transaction. A
// REPEATABLE READ transaction that loses the claim token row or the partial
// unique index is retried; the retry then observes the committed active claim
// and returns already_claimed.
const claimRetries = 3

// Dispatch is the transactional dispatch claim store.
type Dispatch struct {
	pool   *pgxpool.Pool
	reader *source.Reader
	writer *Writer
}

// NewDispatch creates the dispatch store over the observer runtime pool and
// the schema holding the observer views (OBS-012e).
func NewDispatch(pool *pgxpool.Pool, schema string) *Dispatch {
	return &Dispatch{pool: pool, reader: source.NewReader(schema), writer: NewWriter(pool)}
}

// Claim creates an active claim of one review result (API-018/API-019).
func (d *Dispatch) Claim(ctx context.Context, req dispatch.ClaimRequest) (dispatch.Claim, error) {
	var lastErr error
	var resultKey string
	for attempt := 0; attempt < claimRetries; attempt++ {
		if attempt > 0 {
			if err := waitRetry(ctx, attempt); err != nil {
				return dispatch.Claim{}, err
			}
		}
		claim, key, err := d.claimOnce(ctx, req)
		if err == nil {
			return claim, nil
		}
		if key != "" {
			resultKey = key
		}
		// A concurrent claim serializes on the claim token row or the active
		// claim index. Both are transient: the retry sees the committed state.
		if isSerializationFailure(err) {
			lastErr = err
			continue
		}
		return claim, err
	}

	// The retries were exhausted on a transient conflict. Re-read the
	// committed state of the canonical result_key: a concurrent winner turns
	// the outcome into already_claimed instead of a generic internal error.
	if resultKey != "" {
		active, err := d.hasActiveClaim(ctx, resultKey)
		if err != nil {
			return dispatch.Claim{}, fmt.Errorf("store: claim retries exhausted: %v: %w", lastErr, err)
		}
		if active {
			return dispatch.Claim{}, dispatch.ErrAlreadyClaimed
		}
	}
	return dispatch.Claim{}, fmt.Errorf("store: claim retries exhausted: %w", lastErr)
}

// waitRetry sleeps for a small jittered backoff between claim attempts. The
// wait honours the request context and uses no external dependency.
func waitRetry(ctx context.Context, attempt int) error {
	base := 5*time.Millisecond + time.Duration(rand.IntN(11))*time.Millisecond
	timer := time.NewTimer(base * time.Duration(attempt))
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// hasActiveClaim re-reads the committed active claim of a canonical
// result_key after the claim retries were exhausted.
func (d *Dispatch) hasActiveClaim(ctx context.Context, resultKey string) (bool, error) {
	var exists bool
	if err := d.pool.QueryRow(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM observer.observer_dispatch_claims
			WHERE result_key = $1 AND status = 'active')`, resultKey).Scan(&exists); err != nil {
		return false, fmt.Errorf("store: re-read the active claim: %w", err)
	}
	return exists, nil
}

func (d *Dispatch) claimOnce(ctx context.Context, req dispatch.ClaimRequest) (dispatch.Claim, string, error) {
	tx, err := d.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.RepeatableRead})
	if err != nil {
		return dispatch.Claim{}, "", fmt.Errorf("store: begin claim: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockRequestKey(ctx, tx, req.ConsumerID, "claim", req.RequestKey); err != nil {
		return dispatch.Claim{}, "", err
	}

	// Replay runs before any state check (API-004, API-022).
	stored, found, err := readStoredResponse(ctx, tx, req.ConsumerID, "claim", req.RequestKey)
	if err != nil {
		return dispatch.Claim{}, "", err
	}
	if found {
		if stored.Fingerprint != req.Fingerprint {
			return dispatch.Claim{}, "", dispatch.ErrIdempotencyConflict
		}
		var claim dispatch.Claim
		if err := json.Unmarshal(stored.Response, &claim); err != nil {
			return dispatch.Claim{}, "", fmt.Errorf("store: decode stored claim: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return dispatch.Claim{}, "", fmt.Errorf("store: commit claim replay: %w", err)
		}
		return claim, "", nil
	}

	ev, err := d.loadClaimTarget(ctx, tx, req)
	if err != nil {
		return dispatch.Claim{}, "", err
	}

	// An event that never was review_ready is not a review claim target; it
	// is not superseded because its own state is unchanged (API-019 step 2).
	if ev.EventType != events.TypeReviewReady || ev.SupersededAt != nil || ev.DeliverySupersededAt != nil {
		return dispatch.Claim{}, "", dispatch.ErrTaskNotReviewable
	}

	now := time.Now().UTC()
	live, err := d.readLive(ctx, tx, ev.TaskID)
	if err != nil {
		if errors.Is(err, source.ErrNotFound) {
			// The task disappeared from the live view: the event no longer
			// matches the live snapshot.
			return dispatch.Claim{}, "", d.supersedeAndFail(
				ctx, tx, ev, "state_changed", now, dispatch.ErrTaskNotReviewable)
		}
		return dispatch.Claim{}, "", fmt.Errorf("%w: %v", dispatch.ErrSourceUnavailable, err)
	}
	if !eventMatchesLive(ev, live) {
		return dispatch.Claim{}, "", d.supersedeAndFail(
			ctx, tx, ev, "state_changed", now, dispatch.ErrTaskNotReviewable)
	}

	// A canonical reviewed run without run_git_results does not identify a
	// reviewable result. The event stays actionable, so it is not superseded;
	// the claim is rejected with a machine-readable reason.
	if live.git == nil {
		return dispatch.Claim{}, "", dispatch.TaskNotReviewableError{
			Reason: "reviewed_run_has_no_git_result"}
	}

	// A stale expected value does not supersede an actual event (API-019
	// step 5): the event can still be claimed with the current result.
	if req.Expected != nil && !expectedMatchesLive(live, *req.Expected) {
		return dispatch.Claim{}, "", dispatch.ErrStaleRevision
	}

	headCommit := live.git.HeadCommit
	resultKey, err := events.ResultKey(ev.TaskID, live.run.ID, live.run.RunTaskRevision, headCommit)
	if err != nil {
		return dispatch.Claim{}, "", fmt.Errorf("store: build the result key: %w", err)
	}

	// Lazy expiry closes an expired active claim without incrementing
	// claim_token (STORE-014); the token grows only for a new active claim.
	if err := expireStaleClaims(ctx, tx, resultKey, now); err != nil {
		return dispatch.Claim{}, resultKey, err
	}
	var activeClaimID string
	err = tx.QueryRow(ctx, `
		SELECT claim_id FROM observer.observer_dispatch_claims
		WHERE result_key = $1 AND status = 'active'
		LIMIT 1`, resultKey).Scan(&activeClaimID)
	switch {
	case err == nil:
		return dispatch.Claim{}, resultKey, dispatch.ErrAlreadyClaimed
	case errors.Is(err, pgx.ErrNoRows):
	default:
		return dispatch.Claim{}, resultKey, fmt.Errorf("store: read the active claim: %w", err)
	}

	token, err := nextClaimToken(ctx, tx, resultKey, now)
	if err != nil {
		return dispatch.Claim{}, resultKey, err
	}

	claimID := "clm_" + uuid.NewString()
	leaseExpiresAt := now.Add(req.TTL)
	_, err = tx.Exec(ctx, `
		INSERT INTO observer.observer_dispatch_claims
			(claim_id, delivery_id, event_id, consumer_id, result_key, task_id, run_id,
			 run_task_revision, head_commit, status, lease_expires_at, claim_token,
			 created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'active', $10, $11, $12, $12)`,
		claimID, ev.DeliveryID, ev.EventID, req.ConsumerID, resultKey, ev.TaskID,
		live.run.ID, live.run.RunTaskRevision, &headCommit, leaseExpiresAt, token, now)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" &&
			pgErr.ConstraintName == "observer_dispatch_claims_active_result_key_idx" {
			return dispatch.Claim{}, resultKey, dispatch.ErrAlreadyClaimed
		}
		return dispatch.Claim{}, resultKey, fmt.Errorf("store: insert claim: %w", err)
	}

	// The lifecycle version is advisory only; the expected check above
	// used the run content token (live.run), never this number.
	lifecycleRevision := live.task.Revision
	contentRevision := live.task.ContentRevision
	claim := dispatch.Claim{
		ClaimID:                claimID,
		DeliveryID:             ev.DeliveryID,
		EventID:                ev.EventID,
		ConsumerID:             req.ConsumerID,
		Status:                 claimStatusActive,
		LeaseExpiresAt:         leaseExpiresAt,
		ClaimToken:             token,
		TaskID:                 ev.TaskID,
		RunID:                  live.run.ID,
		ReviewedRunID:          live.run.ID,
		RunTaskRevision:        live.run.RunTaskRevision,
		CurrentTaskRevision:    &lifecycleRevision,
		CurrentContentRevision: &contentRevision,
		HeadCommit:             headCommit,
	}

	if err := insertDispatchAudit(ctx, tx, req.ConsumerID, "claim", ev.DeliveryID, &claimID,
		req.RequestKey, claimStatusActive); err != nil {
		return dispatch.Claim{}, resultKey, err
	}
	if err := insertStoredResponse(ctx, tx, req.ConsumerID, "claim", req.RequestKey,
		req.Fingerprint, claim); err != nil {
		return dispatch.Claim{}, resultKey, err
	}
	if err := tx.Commit(ctx); err != nil {
		return dispatch.Claim{}, resultKey, fmt.Errorf("store: commit claim: %w", err)
	}
	return claim, resultKey, nil
}

// ByEvent returns the claim of the consumer by event (API-022a): the highest
// claim_token, then active, then the latest created_at, then claim_id.
func (d *Dispatch) ByEvent(ctx context.Context, consumerID string, eventID uuid.UUID) (dispatch.Claim, error) {
	var claim dispatch.Claim
	var deliveryID *string
	var leaseExpiresAt time.Time
	var headCommit *string
	var taskID, runID pgtype.UUID
	err := d.pool.QueryRow(ctx, `
		SELECT claim_id, delivery_id, event_id, consumer_id, status, lease_expires_at,
		       claim_token, task_id, run_id, run_task_revision, head_commit
		FROM observer.observer_dispatch_claims
		WHERE consumer_id = $1 AND event_id = $2
		ORDER BY claim_token DESC, (status = 'active') DESC, created_at DESC, claim_id DESC
		LIMIT 1`, consumerID, eventID).
		Scan(&claim.ClaimID, &deliveryID, &claim.EventID, &claim.ConsumerID, &claim.Status,
			&leaseExpiresAt, &claim.ClaimToken, &taskID, &runID, &claim.RunTaskRevision, &headCommit)
	if errors.Is(err, pgx.ErrNoRows) {
		return dispatch.Claim{}, dispatch.ErrNotFound
	}
	if err != nil {
		return dispatch.Claim{}, fmt.Errorf("store: read the claim by event: %w", err)
	}
	claim.DeliveryID = deliveryID
	claim.LeaseExpiresAt = leaseExpiresAt
	claim.TaskID = uuid.UUID(taskID.Bytes)
	claim.RunID = uuid.UUID(runID.Bytes)
	claim.ReviewedRunID = claim.RunID
	if headCommit != nil {
		claim.HeadCommit = *headCommit
	}
	return claim, nil
}

// Heartbeat extends the lease of an active claim. The order of checks is
// owner -> active/expired -> claim_token (API-029). An expired lease wins over
// a stale token and is never restored by a heartbeat.
func (d *Dispatch) Heartbeat(ctx context.Context, req dispatch.HeartbeatRequest) (dispatch.HeartbeatResponse, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return dispatch.HeartbeatResponse{}, fmt.Errorf("store: begin heartbeat: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockRequestKey(ctx, tx, req.ConsumerID, "heartbeat", req.RequestKey); err != nil {
		return dispatch.HeartbeatResponse{}, err
	}
	stored, found, err := readStoredResponse(ctx, tx, req.ConsumerID, "heartbeat", req.RequestKey)
	if err != nil {
		return dispatch.HeartbeatResponse{}, err
	}
	if found {
		if stored.Fingerprint != req.Fingerprint {
			return dispatch.HeartbeatResponse{}, dispatch.ErrIdempotencyConflict
		}
		var response dispatch.HeartbeatResponse
		if err := json.Unmarshal(stored.Response, &response); err != nil {
			return dispatch.HeartbeatResponse{}, fmt.Errorf("store: decode stored heartbeat: %w", err)
		}
		if err := tx.Commit(ctx); err != nil {
			return dispatch.HeartbeatResponse{}, fmt.Errorf("store: commit heartbeat replay: %w", err)
		}
		return response, nil
	}

	now := time.Now().UTC()
	row, err := loadClaimForUpdate(ctx, tx, req.ClaimID, req.ConsumerID)
	if err != nil {
		return dispatch.HeartbeatResponse{}, err
	}
	expired, err := expireIfNeeded(ctx, tx, row, now)
	if err != nil {
		return dispatch.HeartbeatResponse{}, err
	}
	if expired {
		// Commit the expired state before reporting the lease outcome, so a
		// later heartbeat cannot restore it.
		if err := tx.Commit(ctx); err != nil {
			return dispatch.HeartbeatResponse{}, fmt.Errorf("store: commit claim expiry: %w", err)
		}
		return dispatch.HeartbeatResponse{}, dispatch.ErrLeaseExpired
	}
	if row.Status != claimStatusActive {
		// A released, completed or expired claim has no live lease to extend.
		return dispatch.HeartbeatResponse{}, dispatch.ErrLeaseExpired
	}
	if row.ClaimToken != req.ClaimToken {
		return dispatch.HeartbeatResponse{}, dispatch.ErrStaleClaimToken
	}

	leaseExpiresAt := extendLease(row, req.TTL, now)
	if _, err := tx.Exec(ctx, `
		UPDATE observer.observer_dispatch_claims
		SET lease_expires_at = $2, updated_at = $3
		WHERE claim_id = $1`, row.ClaimID, leaseExpiresAt, now); err != nil {
		return dispatch.HeartbeatResponse{}, fmt.Errorf("store: extend the claim lease: %w", err)
	}
	response := dispatch.HeartbeatResponse{
		ClaimID:        row.ClaimID,
		Status:         claimStatusActive,
		LeaseExpiresAt: leaseExpiresAt,
		ClaimToken:     row.ClaimToken,
	}
	if err := insertDispatchAudit(ctx, tx, req.ConsumerID, "heartbeat", row.DeliveryID,
		&row.ClaimID, req.RequestKey, claimStatusActive); err != nil {
		return dispatch.HeartbeatResponse{}, err
	}
	if err := insertStoredResponse(ctx, tx, req.ConsumerID, "heartbeat", req.RequestKey,
		req.Fingerprint, response); err != nil {
		return dispatch.HeartbeatResponse{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return dispatch.HeartbeatResponse{}, fmt.Errorf("store: commit heartbeat: %w", err)
	}
	return response, nil
}

// Release moves an active claim to released and frees the result_key
// exclusivity (API-025/API-026). TaskMesh and the delivery are untouched.
func (d *Dispatch) Release(ctx context.Context, req dispatch.ReleaseRequest) (dispatch.State, error) {
	return d.closeClaim(ctx, closeParams{
		consumerID:  req.ConsumerID,
		claimID:     req.ClaimID,
		requestKey:  req.RequestKey,
		fingerprint: req.Fingerprint,
		claimToken:  req.ClaimToken,
		operation:   "release",
	})
}

// Complete moves an active claim to completed as observer bookkeeping
// (API-027/API-028). It does not ack the delivery and does not mean a
// successful task_review.
func (d *Dispatch) Complete(ctx context.Context, req dispatch.CompleteRequest) (dispatch.State, error) {
	return d.closeClaim(ctx, closeParams{
		consumerID:  req.ConsumerID,
		claimID:     req.ClaimID,
		requestKey:  req.RequestKey,
		fingerprint: req.Fingerprint,
		claimToken:  req.ClaimToken,
		operation:   "complete",
	})
}

type closeParams struct {
	consumerID  string
	claimID     string
	requestKey  string
	fingerprint string
	claimToken  int64
	// operation is "release" or "complete".
	operation string
}

func (d *Dispatch) closeClaim(ctx context.Context, params closeParams) (dispatch.State, error) {
	tx, err := d.pool.Begin(ctx)
	if err != nil {
		return dispatch.State{}, fmt.Errorf("store: begin %s: %w", params.operation, err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := lockRequestKey(ctx, tx, params.consumerID, params.operation, params.requestKey); err != nil {
		return dispatch.State{}, err
	}
	stored, found, err := readStoredResponse(ctx, tx, params.consumerID, params.operation, params.requestKey)
	if err != nil {
		return dispatch.State{}, err
	}
	if found {
		if stored.Fingerprint != params.fingerprint {
			return dispatch.State{}, dispatch.ErrIdempotencyConflict
		}
		var state dispatch.State
		if err := json.Unmarshal(stored.Response, &state); err != nil {
			return dispatch.State{}, fmt.Errorf("store: decode stored %s: %w", params.operation, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return dispatch.State{}, fmt.Errorf("store: commit %s replay: %w", params.operation, err)
		}
		return state, nil
	}

	now := time.Now().UTC()
	row, err := loadClaimForUpdate(ctx, tx, params.claimID, params.consumerID)
	if err != nil {
		return dispatch.State{}, err
	}
	expired, err := expireIfNeeded(ctx, tx, row, now)
	if err != nil {
		return dispatch.State{}, err
	}
	if expired {
		// Commit the expired state before reporting the lease outcome, so a
		// later heartbeat cannot restore it.
		if err := tx.Commit(ctx); err != nil {
			return dispatch.State{}, fmt.Errorf("store: commit claim expiry: %w", err)
		}
		return dispatch.State{}, dispatch.ErrLeaseExpired
	}

	switch row.Status {
	case claimStatusActive:
		if row.ClaimToken != params.claimToken {
			return dispatch.State{}, dispatch.ErrStaleClaimToken
		}
		next := "released"
		column := "released_at"
		if params.operation == "complete" {
			next = "completed"
			column = "completed_at"
		}
		if _, err := tx.Exec(ctx, `
			UPDATE observer.observer_dispatch_claims
			SET status = $2, `+column+` = $3, updated_at = $3
			WHERE claim_id = $1`, row.ClaimID, next, now); err != nil {
			return dispatch.State{}, fmt.Errorf("store: %s the claim: %w", params.operation, err)
		}
		if err := insertDispatchAudit(ctx, tx, params.consumerID, params.operation,
			row.DeliveryID, &row.ClaimID, params.requestKey, next); err != nil {
			return dispatch.State{}, err
		}
		state := dispatch.State{ClaimID: row.ClaimID, Status: next}
		if err := insertStoredResponse(ctx, tx, params.consumerID, params.operation,
			params.requestKey, params.fingerprint, state); err != nil {
			return dispatch.State{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return dispatch.State{}, fmt.Errorf("store: commit %s: %w", params.operation, err)
		}
		return state, nil
	case "released", "completed":
		// A terminal claim is idempotent: the current state is returned and
		// no new domain mutation happens.
		state := dispatch.State{ClaimID: row.ClaimID, Status: row.Status}
		if err := insertDispatchAudit(ctx, tx, params.consumerID, params.operation,
			row.DeliveryID, &row.ClaimID, params.requestKey, row.Status); err != nil {
			return dispatch.State{}, err
		}
		if err := insertStoredResponse(ctx, tx, params.consumerID, params.operation,
			params.requestKey, params.fingerprint, state); err != nil {
			return dispatch.State{}, err
		}
		if err := tx.Commit(ctx); err != nil {
			return dispatch.State{}, fmt.Errorf("store: commit %s: %w", params.operation, err)
		}
		return state, nil
	default:
		// The claim was already expired by an earlier operation.
		return dispatch.State{}, dispatch.ErrLeaseExpired
	}
}

// ---------------------------------------------------------------------------
// Target loading and live check
// ---------------------------------------------------------------------------

// dispatchEvent is the stored event plus the optional delivery of the claim
// request. The event_id and delivery_id are input parameters, never the result
// identity (STORE-005).
type dispatchEvent struct {
	EventID              uuid.UUID
	ProjectID            uuid.UUID
	TaskID               uuid.UUID
	EventType            string
	RunID                *uuid.UUID
	RunTaskRevision      *int64
	BaseCommit           *string
	HeadCommit           *string
	ResultRef            *string
	SupersededAt         *time.Time
	DeliveryID           *string
	DeliverySupersededAt *time.Time
}

func (d *Dispatch) loadClaimTarget(ctx context.Context, tx pgx.Tx, req dispatch.ClaimRequest) (*dispatchEvent, error) {
	switch {
	case req.DeliveryID != nil:
		ev, err := d.loadEventByDelivery(ctx, tx, *req.DeliveryID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, dispatch.ErrNotFound
		}
		if err != nil {
			return nil, fmt.Errorf("store: read the claim delivery: %w", err)
		}
		owner := ""
		if err := tx.QueryRow(ctx, `
			SELECT consumer_id FROM observer.observer_deliveries WHERE delivery_id = $1`,
			*req.DeliveryID).Scan(&owner); err != nil {
			return nil, fmt.Errorf("store: read the delivery owner: %w", err)
		}
		if owner != req.ConsumerID {
			// A delivery of another consumer does not exist for this consumer
			// (OBSSEC-003, no existence leak).
			return nil, dispatch.ErrNotFound
		}
		if !containsProject(req.Allowlist, ev.ProjectID) {
			return nil, dispatch.ErrForbidden
		}
		return ev, nil
	case req.EventID != nil:
		ev, err := d.loadEventByID(ctx, tx, *req.EventID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, dispatch.ErrNotFound
		}
		if err != nil {
			return nil, fmt.Errorf("store: read the claim event: %w", err)
		}
		if !containsProject(req.Allowlist, ev.ProjectID) {
			return nil, dispatch.ErrForbidden
		}
		// A claim by event without a delivery requires an enabled
		// subscription of the consumer for the project and event type
		// (STORE-002a). With a delivery of its own, ownership is enough.
		var ownsDelivery bool
		if err := tx.QueryRow(ctx, `
			SELECT EXISTS (
				SELECT 1 FROM observer.observer_deliveries
				WHERE event_id = $1 AND consumer_id = $2)`,
			ev.EventID, req.ConsumerID).Scan(&ownsDelivery); err != nil {
			return nil, fmt.Errorf("store: read the event delivery: %w", err)
		}
		if !ownsDelivery {
			var subscribed bool
			if err := tx.QueryRow(ctx, `
				SELECT EXISTS (
					SELECT 1 FROM observer.observer_subscriptions AS s
					JOIN observer.observer_consumers AS c ON c.consumer_id = s.consumer_id
					WHERE s.consumer_id = $1 AND s.project_id = $2
					  AND s.enabled AND c.enabled AND c.revoked_at IS NULL
					  AND $3 = ANY(s.event_types)
					  AND $2 = ANY(c.project_allowlist))`,
				req.ConsumerID, ev.ProjectID, ev.EventType).Scan(&subscribed); err != nil {
				return nil, fmt.Errorf("store: read the claim subscription: %w", err)
			}
			if !subscribed {
				return nil, dispatch.ErrForbidden
			}
		}
		return ev, nil
	default:
		return nil, dispatch.ErrNotFound
	}
}

func (d *Dispatch) loadEventByDelivery(ctx context.Context, tx pgx.Tx, deliveryID string) (*dispatchEvent, error) {
	row := tx.QueryRow(ctx, `
		SELECT d.delivery_id, d.superseded_at,
		       e.event_id, e.event_type, e.project_id, e.task_id, e.run_id,
		       e.run_task_revision, e.base_commit, e.head_commit, e.result_ref, e.superseded_at
		FROM observer.observer_deliveries AS d
		JOIN observer.observer_events AS e ON e.event_id = d.event_id
		WHERE d.delivery_id = $1`, deliveryID)

	ev := &dispatchEvent{}
	var eventID, projectID, taskID, runID pgtype.UUID
	if err := row.Scan(&ev.DeliveryID, &ev.DeliverySupersededAt, &eventID, &ev.EventType,
		&projectID, &taskID, &runID, &ev.RunTaskRevision, &ev.BaseCommit, &ev.HeadCommit,
		&ev.ResultRef, &ev.SupersededAt); err != nil {
		return nil, err
	}
	ev.EventID = uuid.UUID(eventID.Bytes)
	ev.ProjectID = uuid.UUID(projectID.Bytes)
	ev.TaskID = uuid.UUID(taskID.Bytes)
	if runID.Valid {
		id := uuid.UUID(runID.Bytes)
		ev.RunID = &id
	}
	return ev, nil
}

func (d *Dispatch) loadEventByID(ctx context.Context, tx pgx.Tx, eventID uuid.UUID) (*dispatchEvent, error) {
	row := tx.QueryRow(ctx, `
		SELECT event_id, event_type, project_id, task_id, run_id, run_task_revision,
		       base_commit, head_commit, result_ref, superseded_at
		FROM observer.observer_events
		WHERE event_id = $1`, eventID)

	ev := &dispatchEvent{}
	var storedID, projectID, taskID, runID pgtype.UUID
	if err := row.Scan(&storedID, &ev.EventType, &projectID, &taskID, &runID,
		&ev.RunTaskRevision, &ev.BaseCommit, &ev.HeadCommit, &ev.ResultRef,
		&ev.SupersededAt); err != nil {
		return nil, err
	}
	ev.EventID = uuid.UUID(storedID.Bytes)
	ev.ProjectID = uuid.UUID(projectID.Bytes)
	ev.TaskID = uuid.UUID(taskID.Bytes)
	if runID.Valid {
		id := uuid.UUID(runID.Bytes)
		ev.RunID = &id
	}
	return ev, nil
}

// liveResult is the canonical live TaskMesh snapshot of one claim target.
type liveResult struct {
	task *source.Task
	run  *source.Run
	git  *source.GitResult
}

// readLive reads the live snapshot through the observer views inside the claim
// transaction. A missing task is reported as source.ErrNotFound; any other
// error makes the claim fail closed.
func (d *Dispatch) readLive(ctx context.Context, tx pgx.Tx, taskID uuid.UUID) (*liveResult, error) {
	task, err := d.reader.Task(ctx, tx, taskID)
	if err != nil {
		return nil, err
	}
	runs, err := d.reader.SucceededRuns(ctx, tx, taskID)
	if err != nil {
		return nil, err
	}
	reviewed := events.CanonicalReviewedRun(runs)
	var git *source.GitResult
	if reviewed != nil {
		git, err = d.reader.GitResult(ctx, tx, reviewed.ID)
		if err != nil {
			return nil, err
		}
	}
	return &liveResult{task: task, run: reviewed, git: git}, nil
}

// eventMatchesLive applies STORE-018 to a review_ready event. It deliberately
// never compares run_task_revision with tasks.revision and never uses
// tasks.current_run_id (OBS-012c).
func eventMatchesLive(ev *dispatchEvent, live *liveResult) bool {
	if live == nil || live.task == nil || live.run == nil {
		return false
	}
	if live.task.Status != events.StatusReview {
		return false
	}
	if live.task.ProjectID != ev.ProjectID {
		return false
	}
	if ev.RunID == nil || *ev.RunID != live.run.ID {
		return false
	}
	if ev.RunTaskRevision == nil || *ev.RunTaskRevision != live.run.RunTaskRevision {
		return false
	}
	return gitMatchesEvent(live.git, ev)
}

func gitMatchesEvent(git *source.GitResult, ev *dispatchEvent) bool {
	if git == nil {
		return ev.BaseCommit == nil && ev.HeadCommit == nil && ev.ResultRef == nil
	}
	return nullableStringEqual(ev.BaseCommit, git.BaseCommit) &&
		nullableStringEqual(ev.HeadCommit, git.HeadCommit) &&
		nullableStringEqual(ev.ResultRef, git.ResultRef)
}

func nullableStringEqual(value *string, want string) bool {
	return value != nil && *value == want
}

func expectedMatchesLive(live *liveResult, expected dispatch.Expected) bool {
	if live == nil || live.run == nil {
		return false
	}
	if live.run.ID != expected.RunID || live.run.RunTaskRevision != expected.RunTaskRevision {
		return false
	}
	base, head, ref := "", "", ""
	if live.git != nil {
		base, head, ref = live.git.BaseCommit, live.git.HeadCommit, live.git.ResultRef
	}
	return base == expected.BaseCommit && head == expected.HeadCommit && ref == expected.ResultRef
}

// supersedeAndFail marks the event and all of its deliveries superseded, then
// commits that state change and returns the domain error. The supersede must
// survive the failed claim (STORE-018).
func (d *Dispatch) supersedeAndFail(ctx context.Context, tx pgx.Tx, ev *dispatchEvent,
	reason string, at time.Time, failure error) error {

	if _, _, err := d.writer.SupersedeEvent(ctx, tx, ev.EventID, reason, at); err != nil {
		return err
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("store: commit supersede: %w", err)
	}
	return failure
}

// ---------------------------------------------------------------------------
// Claim row helpers
// ---------------------------------------------------------------------------

type claimRow struct {
	ClaimID        string
	ConsumerID     string
	DeliveryID     *string
	Status         string
	LeaseExpiresAt time.Time
	ClaimToken     int64
	CreatedAt      time.Time
}

// loadClaimForUpdate reads the claim for a mutation and hides claims of other
// consumers (owner check first, API-029).
func loadClaimForUpdate(ctx context.Context, tx pgx.Tx, claimID, consumerID string) (*claimRow, error) {
	row := &claimRow{}
	err := tx.QueryRow(ctx, `
		SELECT claim_id, consumer_id, delivery_id, status, lease_expires_at, claim_token, created_at
		FROM observer.observer_dispatch_claims
		WHERE claim_id = $1
		FOR UPDATE`, claimID).
		Scan(&row.ClaimID, &row.ConsumerID, &row.DeliveryID, &row.Status,
			&row.LeaseExpiresAt, &row.ClaimToken, &row.CreatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, dispatch.ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("store: read the claim: %w", err)
	}
	if row.ConsumerID != consumerID {
		return nil, dispatch.ErrNotFound
	}
	return row, nil
}

// expireIfNeeded lazily marks an active claim whose lease is over as expired.
// It does not commit: the caller commits the state change and then reports
// lease_expired, so a heartbeat never restores the lease (STORE-014, API-024).
func expireIfNeeded(ctx context.Context, tx pgx.Tx, row *claimRow, now time.Time) (bool, error) {
	if row.Status != claimStatusActive || now.Before(row.LeaseExpiresAt) {
		return false, nil
	}
	if _, err := tx.Exec(ctx, `
		UPDATE observer.observer_dispatch_claims
		SET status = 'expired', updated_at = $2
		WHERE claim_id = $1`, row.ClaimID, now); err != nil {
		return false, fmt.Errorf("store: expire the claim: %w", err)
	}
	return true, nil
}

func expireStaleClaims(ctx context.Context, tx pgx.Tx, resultKey string, now time.Time) error {
	if _, err := tx.Exec(ctx, `
		UPDATE observer.observer_dispatch_claims
		SET status = 'expired', updated_at = $2
		WHERE result_key = $1 AND status = 'active' AND lease_expires_at <= $2`,
		resultKey, now); err != nil {
		return fmt.Errorf("store: expire stale claims: %w", err)
	}
	return nil
}

func nextClaimToken(ctx context.Context, tx pgx.Tx, resultKey string, now time.Time) (int64, error) {
	var token int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO observer.observer_claim_tokens (result_key, last_token, updated_at)
		VALUES ($1, 1, $2)
		ON CONFLICT (result_key) DO UPDATE
		SET last_token = observer.observer_claim_tokens.last_token + 1, updated_at = $2
		RETURNING last_token`, resultKey, now).Scan(&token); err != nil {
		return 0, fmt.Errorf("store: allocate the claim token: %w", err)
	}
	return token, nil
}

// extendLease returns the new lease: now + TTL, capped at created_at +
// MaxLease and never shorter than the current lease (STORE-017).
func extendLease(row *claimRow, ttl time.Duration, now time.Time) time.Time {
	lease := now.Add(ttl)
	if cap := row.CreatedAt.Add(dispatch.MaxLease); lease.After(cap) {
		lease = cap
	}
	if lease.Before(row.LeaseExpiresAt) {
		lease = row.LeaseExpiresAt
	}
	return lease
}

// ---------------------------------------------------------------------------
// Idempotency, audit and retry helpers
// ---------------------------------------------------------------------------

type storedResponse struct {
	Fingerprint string
	Response    []byte
}

func lockRequestKey(ctx context.Context, tx pgx.Tx, consumerID, operation, requestKey string) error {
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		consumerID+"|"+operation+"|"+requestKey); err != nil {
		return fmt.Errorf("store: lock the idempotency key: %w", err)
	}
	return nil
}

func readStoredResponse(ctx context.Context, tx pgx.Tx, consumerID, operation,
	requestKey string) (storedResponse, bool, error) {

	var stored storedResponse
	err := tx.QueryRow(ctx, `
		SELECT fingerprint, response FROM observer.observer_idempotency
		WHERE consumer_id = $1 AND operation = $2 AND request_key = $3`,
		consumerID, operation, requestKey).Scan(&stored.Fingerprint, &stored.Response)
	if errors.Is(err, pgx.ErrNoRows) {
		return storedResponse{}, false, nil
	}
	if err != nil {
		return storedResponse{}, false, fmt.Errorf("store: read the idempotency record: %w", err)
	}
	return stored, true, nil
}

func insertStoredResponse(ctx context.Context, tx pgx.Tx, consumerID, operation,
	requestKey, fingerprint string, response any) error {

	payload, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("store: encode the idempotent response: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO observer.observer_idempotency
			(consumer_id, operation, request_key, fingerprint, response)
		VALUES ($1, $2, $3, $4, $5)`,
		consumerID, operation, requestKey, fingerprint, json.RawMessage(payload)); err != nil {
		return fmt.Errorf("store: insert the idempotency record: %w", err)
	}
	return nil
}

func insertDispatchAudit(ctx context.Context, tx pgx.Tx, consumerID, operation string,
	deliveryID *string, claimID *string, requestKey, result string) error {

	if _, err := tx.Exec(ctx, `
		INSERT INTO observer.observer_audit
			(consumer_id, operation, delivery_id, claim_id, request_key_hash, result)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		consumerID, operation, deliveryID, claimID, auditHash(requestKey), result); err != nil {
		return fmt.Errorf("store: insert the dispatch audit row: %w", err)
	}
	return nil
}

// isSerializationFailure reports a transient conflict of the REPEATABLE READ
// claim transaction: a concurrent update of the claim token row or of the
// active claim.
func isSerializationFailure(err error) bool {
	var pgErr *pgconn.PgError
	if !errors.As(err, &pgErr) {
		return false
	}
	return pgErr.Code == "40001" || pgErr.Code == "40P01"
}
