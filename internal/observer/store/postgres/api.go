// Package postgres implements the observer read API queries and the ack
// transaction (OBS-IMP-006).
//
// This file only adds new SQL on top of the outbox writer. It never touches
// TaskMesh: deliveries, the mutation journal, audit and idempotency rows live
// in the observer schema.
package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Delivery read errors mapped by the HTTP layer.
var (
	// ErrDeliveryNotFound is returned when the delivery does not exist.
	ErrDeliveryNotFound = errors.New("store: delivery not found")
	// ErrDeliveryForbidden is returned for a delivery of another consumer or
	// a project outside the consumer allowlist.
	ErrDeliveryForbidden = errors.New("store: delivery is not accessible to the consumer")
	// ErrIdempotencyConflict is returned for a request key reused with a
	// different fingerprint.
	ErrIdempotencyConflict = errors.New("store: idempotency key conflict")
)

// DeliveryExpiredError reports an ack of an expired delivery (API-017).
type DeliveryExpiredError struct{}

func (DeliveryExpiredError) Error() string { return "store: delivery expired" }

// EventRead is one observer event row in the read model (EVT-001).
type EventRead struct {
	EventID         uuid.UUID
	EventCursor     int64
	EventKey        string
	EventType       string
	ProjectID       uuid.UUID
	ProjectName     string
	TaskID          uuid.UUID
	TaskTitle       string
	Status          string
	RunTaskRevision *int64
	RunID           *uuid.UUID
	Attempt         *int32
	SourceCursor    string
	BaseCommit      *string
	HeadCommit      *string
	ResultRef       *string
	TaskUpdatedAt   *time.Time
	CreatedAt       time.Time
}

// ClaimRead is the active claim summary of the consumer's own claim.
type ClaimRead struct {
	ClaimID        string
	Status         string
	LeaseExpiresAt time.Time
	ClaimToken     int64
}

// DeliveryRead is the current state of one delivery with its event.
type DeliveryRead struct {
	DeliveryID       string
	DeliveryCursor   int64
	Status           string
	CreatedAt        time.Time
	DeliveredAt      *time.Time
	AckedAt          *time.Time
	SupersededAt     *time.Time
	SupersededReason *string
	Event            EventRead
	ActiveClaim      *ClaimRead
}

// AckResult is the stored and returned ack response.
type AckResult struct {
	DeliveryID string `json:"delivery_id"`
	Status     string `json:"status"`
}

// API serves the observer consumer read API.
type API struct {
	pool *pgxpool.Pool
}

// NewAPI creates the read API over the observer runtime pool.
func NewAPI(pool *pgxpool.Pool) *API {
	return &API{pool: pool}
}

// ListDeliveries returns one page of deliveries of the consumer, limited to
// the allowlisted projects. A pending delivery of the returned page moves to
// delivered in the same transaction: it receives delivered_at but no journal
// row and no new delivery_cursor (STORE-004, read receipt).
//
// The boolean result reports whether another row exists after the page.
func (a *API) ListDeliveries(ctx context.Context, consumerID string,
	allowlist []uuid.UUID, after *int64, limit int) ([]DeliveryRead, bool, error) {

	if limit <= 0 {
		return nil, false, fmt.Errorf("store: delivery limit must be positive")
	}
	afterSeq := int64(0)
	if after != nil {
		afterSeq = *after
	}

	tx, err := a.pool.Begin(ctx)
	if err != nil {
		return nil, false, fmt.Errorf("store: begin delivery page: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	rows, err := tx.Query(ctx, `
		SELECT d.delivery_id, d.delivery_cursor, d.status, d.created_at, d.delivered_at,
		       d.acked_at, d.superseded_at, d.superseded_reason,
		       e.event_id, e.event_cursor, e.event_key, e.event_type, e.project_id,
		       e.project_name, e.task_id, e.task_title, e.status, e.run_task_revision,
		       e.run_id, e.attempt, e.source_cursor, e.base_commit, e.head_commit,
		       e.result_ref, e.task_updated_at, e.created_at,
		       c.claim_id, c.status, c.lease_expires_at, c.claim_token
		FROM observer.observer_deliveries AS d
		JOIN observer.observer_events AS e ON e.event_id = d.event_id
		LEFT JOIN LATERAL (
		    SELECT claim_id, status, lease_expires_at, claim_token
		    FROM observer.observer_dispatch_claims
		    WHERE delivery_id = d.delivery_id
		      AND consumer_id = d.consumer_id
		      AND status = 'active'
		    ORDER BY claim_token DESC
		    LIMIT 1
		) AS c ON true
		WHERE d.consumer_id = $1
		  AND e.project_id = ANY($2::uuid[])
		  AND d.delivery_cursor > $3
		ORDER BY d.delivery_cursor
		LIMIT $4
		FOR UPDATE OF d`, consumerID, projectStrings(allowlist), afterSeq, limit+1)
	if err != nil {
		return nil, false, fmt.Errorf("store: read delivery page: %w", err)
	}

	deliveries := make([]DeliveryRead, 0, limit+1)
	for rows.Next() {
		delivery, err := scanDelivery(rows)
		if err != nil {
			rows.Close()
			return nil, false, err
		}
		deliveries = append(deliveries, *delivery)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, false, fmt.Errorf("store: read delivery page: %w", err)
	}
	rows.Close()

	hasMore := len(deliveries) > limit
	if hasMore {
		deliveries = deliveries[:limit]
	}

	// Read receipt: only the returned page, only pending rows.
	now := time.Now().UTC()
	pending := make([]string, 0, len(deliveries))
	for i := range deliveries {
		if deliveries[i].Status == "pending" {
			pending = append(pending, deliveries[i].DeliveryID)
		}
	}
	if len(pending) > 0 {
		updated, err := tx.Query(ctx, `
			UPDATE observer.observer_deliveries
			SET status = 'delivered', delivered_at = $2
			WHERE delivery_id = ANY($1::text[]) AND status = 'pending'
			RETURNING delivery_id, delivered_at`, pending, now)
		if err != nil {
			return nil, false, fmt.Errorf("store: mark deliveries delivered: %w", err)
		}
		deliveredAt := make(map[string]time.Time, len(pending))
		for updated.Next() {
			var id string
			var at time.Time
			if err := updated.Scan(&id, &at); err != nil {
				updated.Close()
				return nil, false, fmt.Errorf("store: scan delivered receipt: %w", err)
			}
			deliveredAt[id] = at
		}
		if err := updated.Err(); err != nil {
			updated.Close()
			return nil, false, fmt.Errorf("store: mark deliveries delivered: %w", err)
		}
		updated.Close()
		for i := range deliveries {
			if deliveries[i].Status != "pending" {
				continue
			}
			if at, ok := deliveredAt[deliveries[i].DeliveryID]; ok {
				deliveries[i].Status = "delivered"
				deliveries[i].DeliveredAt = &at
			}
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return nil, false, fmt.Errorf("store: commit delivery page: %w", err)
	}
	return deliveries, hasMore, nil
}

// LatestTaskEvent returns the best matching observer event of a task state for
// snapshot enrichment. A non-superseded event of the same status wins; an
// older matching event is a fallback. Nil means the state has no event yet.
func (a *API) LatestTaskEvent(ctx context.Context, taskID uuid.UUID,
	status string) (*EventRead, error) {

	row := a.pool.QueryRow(ctx, `
		SELECT event_id, event_cursor, event_key, event_type, project_id, project_name,
		       task_id, task_title, status, run_task_revision, run_id, attempt,
		       source_cursor, base_commit, head_commit, result_ref, task_updated_at, created_at
		FROM observer.observer_events
		WHERE task_id = $1 AND status = $2
		ORDER BY (superseded_at IS NULL) DESC, event_cursor DESC
		LIMIT 1`, taskID, status)

	event, err := scanEvent(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return event, nil
}

// Ack acknowledges one delivery of the consumer. The idempotency replay runs
// before the state checks (API-004); a new ack appends a journal row, assigns
// a new delivery_cursor and writes the audit row in one transaction. TaskMesh
// is never touched.
func (a *API) Ack(ctx context.Context, consumerID string, allowlist []uuid.UUID,
	deliveryID, requestKey, fingerprint string) (AckResult, error) {

	tx, err := a.pool.Begin(ctx)
	if err != nil {
		return AckResult{}, fmt.Errorf("store: begin ack: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Serialize concurrent requests of the same idempotency key.
	if _, err := tx.Exec(ctx,
		`SELECT pg_advisory_xact_lock(hashtextextended($1, 0))`,
		consumerID+"|ack|"+requestKey); err != nil {
		return AckResult{}, fmt.Errorf("store: lock the idempotency key: %w", err)
	}

	stored, found, err := readIdempotency(ctx, tx, consumerID, "ack", requestKey)
	if err != nil {
		return AckResult{}, err
	}
	if found {
		if stored.Fingerprint != fingerprint {
			return AckResult{}, ErrIdempotencyConflict
		}
		if err := tx.Commit(ctx); err != nil {
			return AckResult{}, fmt.Errorf("store: commit ack replay: %w", err)
		}
		return stored.Result, nil
	}

	var ownerID, status string
	var projectID pgtype.UUID
	err = tx.QueryRow(ctx, `
		SELECT d.consumer_id, d.status, e.project_id
		FROM observer.observer_deliveries AS d
		JOIN observer.observer_events AS e ON e.event_id = d.event_id
		WHERE d.delivery_id = $1
		FOR UPDATE OF d`, deliveryID).Scan(&ownerID, &status, &projectID)
	if errors.Is(err, pgx.ErrNoRows) {
		return AckResult{}, ErrDeliveryNotFound
	}
	if err != nil {
		return AckResult{}, fmt.Errorf("store: read delivery to ack: %w", err)
	}
	if ownerID != consumerID {
		return AckResult{}, ErrDeliveryForbidden
	}
	if !projectID.Valid || !containsProject(allowlist, uuid.UUID(projectID.Bytes)) {
		return AckResult{}, ErrDeliveryForbidden
	}
	if status == "expired" {
		return AckResult{}, DeliveryExpiredError{}
	}

	result := AckResult{DeliveryID: deliveryID, Status: "acked"}
	switch status {
	case "pending", "delivered":
		sequence, err := nextMutationSeq(ctx, tx)
		if err != nil {
			return AckResult{}, err
		}
		if _, err := tx.Exec(ctx, `
			UPDATE observer.observer_deliveries
			SET status = 'acked', acked_at = now(), delivery_cursor = $2
			WHERE delivery_id = $1`, deliveryID, sequence); err != nil {
			return AckResult{}, fmt.Errorf("store: ack delivery: %w", err)
		}
		if err := insertMutation(ctx, tx, sequence, deliveryID, "ack", nil, time.Now().UTC()); err != nil {
			return AckResult{}, err
		}
	case "acked":
		// STORE-008: a repeat ack returns the current state without a second
		// domain mutation.
	default:
		return AckResult{}, fmt.Errorf("store: delivery %s has an unknown status", deliveryID)
	}

	if err := insertAudit(ctx, tx, consumerID, "ack", deliveryID, requestKey, result.Status); err != nil {
		return AckResult{}, err
	}
	if err := insertIdempotency(ctx, tx, consumerID, "ack", requestKey, fingerprint, result); err != nil {
		return AckResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return AckResult{}, fmt.Errorf("store: commit ack: %w", err)
	}
	return result, nil
}

// SnapshotHasMore reports whether the materialized version has a row after
// the given (updated_at, task_id) position.
func (a *API) SnapshotHasMore(ctx context.Context, version int64,
	updatedAt time.Time, taskID uuid.UUID) (bool, error) {

	var exists bool
	if err := a.pool.QueryRow(ctx, `
		SELECT EXISTS (
		    SELECT 1 FROM observer.observer_snapshot_items
		    WHERE snapshot_version = $1
		      AND (updated_at > $2 OR (updated_at = $2 AND task_id > $3))
		)`, version, updatedAt, taskID).Scan(&exists); err != nil {
		return false, fmt.Errorf("store: check the snapshot tail: %w", err)
	}
	return exists, nil
}

type storedIdempotency struct {
	Fingerprint string
	Result      AckResult
}

func readIdempotency(ctx context.Context, tx pgx.Tx, consumerID, operation,
	requestKey string) (storedIdempotency, bool, error) {

	var fingerprint string
	var response []byte
	err := tx.QueryRow(ctx, `
		SELECT fingerprint, response
		FROM observer.observer_idempotency
		WHERE consumer_id = $1 AND operation = $2 AND request_key = $3`,
		consumerID, operation, requestKey).Scan(&fingerprint, &response)
	if errors.Is(err, pgx.ErrNoRows) {
		return storedIdempotency{}, false, nil
	}
	if err != nil {
		return storedIdempotency{}, false, fmt.Errorf("store: read idempotency record: %w", err)
	}
	var result AckResult
	if err := json.Unmarshal(response, &result); err != nil {
		return storedIdempotency{}, false, fmt.Errorf("store: decode stored response: %w", err)
	}
	return storedIdempotency{Fingerprint: fingerprint, Result: result}, true, nil
}

func insertIdempotency(ctx context.Context, tx pgx.Tx, consumerID, operation,
	requestKey, fingerprint string, result AckResult) error {

	payload, err := json.Marshal(result)
	if err != nil {
		return fmt.Errorf("store: encode idempotent response: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO observer.observer_idempotency
			(consumer_id, operation, request_key, fingerprint, response)
		VALUES ($1, $2, $3, $4, $5)`,
		consumerID, operation, requestKey, fingerprint, json.RawMessage(payload)); err != nil {
		return fmt.Errorf("store: insert idempotency record: %w", err)
	}
	return nil
}

func insertAudit(ctx context.Context, tx pgx.Tx, consumerID, operation,
	deliveryID, requestKey, result string) error {

	if _, err := tx.Exec(ctx, `
		INSERT INTO observer.observer_audit
			(consumer_id, operation, delivery_id, request_key_hash, result)
		VALUES ($1, $2, $3, $4, $5)`,
		consumerID, operation, deliveryID, auditHash(requestKey), result); err != nil {
		return fmt.Errorf("store: insert audit row: %w", err)
	}
	return nil
}

func scanDelivery(row pgx.Row) (*DeliveryRead, error) {
	var delivery DeliveryRead
	var eventID, projectID, taskID, runID pgtype.UUID
	var claimID *string
	var claimStatus *string
	var leaseExpiresAt *time.Time
	var claimToken *int64

	if err := row.Scan(
		&delivery.DeliveryID, &delivery.DeliveryCursor, &delivery.Status, &delivery.CreatedAt,
		&delivery.DeliveredAt, &delivery.AckedAt, &delivery.SupersededAt, &delivery.SupersededReason,
		&eventID, &delivery.Event.EventCursor, &delivery.Event.EventKey, &delivery.Event.EventType,
		&projectID, &delivery.Event.ProjectName, &taskID, &delivery.Event.TaskTitle,
		&delivery.Event.Status, &delivery.Event.RunTaskRevision, &runID, &delivery.Event.Attempt,
		&delivery.Event.SourceCursor, &delivery.Event.BaseCommit, &delivery.Event.HeadCommit,
		&delivery.Event.ResultRef, &delivery.Event.TaskUpdatedAt, &delivery.Event.CreatedAt,
		&claimID, &claimStatus, &leaseExpiresAt, &claimToken); err != nil {
		return nil, fmt.Errorf("store: scan delivery: %w", err)
	}
	delivery.Event.EventID = uuid.UUID(eventID.Bytes)
	delivery.Event.ProjectID = uuid.UUID(projectID.Bytes)
	delivery.Event.TaskID = uuid.UUID(taskID.Bytes)
	if runID.Valid {
		value := uuid.UUID(runID.Bytes)
		delivery.Event.RunID = &value
	}
	if claimID != nil && claimStatus != nil && leaseExpiresAt != nil && claimToken != nil {
		delivery.ActiveClaim = &ClaimRead{
			ClaimID:        *claimID,
			Status:         *claimStatus,
			LeaseExpiresAt: *leaseExpiresAt,
			ClaimToken:     *claimToken,
		}
	}
	return &delivery, nil
}

func scanEvent(row pgx.Row) (*EventRead, error) {
	var event EventRead
	var eventID, projectID, taskID, runID pgtype.UUID
	if err := row.Scan(
		&eventID, &event.EventCursor, &event.EventKey, &event.EventType,
		&projectID, &event.ProjectName, &taskID, &event.TaskTitle, &event.Status,
		&event.RunTaskRevision, &runID, &event.Attempt, &event.SourceCursor,
		&event.BaseCommit, &event.HeadCommit, &event.ResultRef,
		&event.TaskUpdatedAt, &event.CreatedAt); err != nil {
		return nil, fmt.Errorf("store: scan event: %w", err)
	}
	event.EventID = uuid.UUID(eventID.Bytes)
	event.ProjectID = uuid.UUID(projectID.Bytes)
	event.TaskID = uuid.UUID(taskID.Bytes)
	if runID.Valid {
		value := uuid.UUID(runID.Bytes)
		event.RunID = &value
	}
	return &event, nil
}

func containsProject(allowlist []uuid.UUID, projectID uuid.UUID) bool {
	for _, allowed := range allowlist {
		if allowed == projectID {
			return true
		}
	}
	return false
}

func projectStrings(projects []uuid.UUID) []string {
	out := make([]string, len(projects))
	for i, project := range projects {
		out[i] = project.String()
	}
	return out
}

func auditHash(requestKey string) string {
	sum := sha256.Sum256([]byte(requestKey))
	return hex.EncodeToString(sum[:])
}
