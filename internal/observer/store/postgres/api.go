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

	"github.com/taskmesh/taskmesh/internal/observer/events"
	"github.com/taskmesh/taskmesh/internal/observer/source"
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
	pool   *pgxpool.Pool
	reader *source.Reader
}

// NewAPI creates the read API over the observer runtime pool and the given
// TaskMesh schema holding the observer views.
func NewAPI(pool *pgxpool.Pool, schema string) *API {
	return &API{pool: pool, reader: source.NewReader(schema)}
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

// SnapshotRow is the materialized task state of one snapshot row. The fields
// come from observer_snapshot_items.payload and do not change between pages
// of one version.
type SnapshotRow struct {
	TaskID    uuid.UUID
	ProjectID uuid.UUID
	TaskTitle string
	Status    string
	Revision  int64
	UpdatedAt time.Time
}

// SnapshotMetadata is the canonical EVT-001 metadata of a snapshot row.
type SnapshotMetadata struct {
	EventID         uuid.UUID
	EventKey        string
	EventType       string
	RunTaskRevision *int64
	RunID           *uuid.UUID
	ReviewedRunID   *uuid.UUID
	Attempt         *int32
	SourceCursor    string
	BaseCommit      *string
	HeadCommit      *string
	ResultRef       *string
	ProjectName     string
	CreatedAt       time.Time
}

// SnapshotEnricher resolves the canonical event metadata of snapshot rows.
// One instance serves one HTTP page request and caches project names.
type SnapshotEnricher struct {
	api      *API
	projects map[uuid.UUID]*source.Project
}

// NewSnapshotEnricher creates a per-request enricher.
func (a *API) NewSnapshotEnricher() *SnapshotEnricher {
	return &SnapshotEnricher{api: a, projects: make(map[uuid.UUID]*source.Project)}
}

// Metadata returns the canonical event metadata of one snapshot row.
//
// A stored observer event of the same task state wins: it is exactly the row
// reconcile materialized. When the state has no event yet (the poll has not
// run, or "done" delivery is disabled), the canonical event is derived with
// events.Normalize from the snapshot state and the read-only TaskMesh views.
// The derived event_key/event_id are therefore identical to the ones reconcile
// will produce later (EVT-003/EVT-003a). The nil result means Normalize found
// no canonical event (for example "review" without a reviewed run) and the row
// is omitted from the response.
//
// versionCreatedAt is Input.Now. Using the version creation time makes
// created_at stable across pages and repeats of one snapshot version; the
// wall clock would change it on every request.
func (e *SnapshotEnricher) Metadata(ctx context.Context, row SnapshotRow,
	versionCreatedAt time.Time) (*SnapshotMetadata, error) {

	project, err := e.project(ctx, row.ProjectID)
	if err != nil {
		return nil, err
	}

	event, err := e.api.LatestTaskEvent(ctx, row.TaskID, row.Status)
	if err != nil {
		return nil, err
	}
	if event != nil {
		metadata := snapshotMetadataFromRead(event)
		if metadata.ProjectName == "" {
			metadata.ProjectName = project.Name
		}
		return metadata, nil
	}

	input := events.Input{
		Task: source.Task{
			ID:        row.TaskID,
			ProjectID: row.ProjectID,
			Title:     row.TaskTitle,
			Status:    row.Status,
			Revision:  row.Revision,
			UpdatedAt: row.UpdatedAt,
		},
		Project:      *project,
		SourceCursor: events.SnapshotSourceCursor(row.TaskID, row.UpdatedAt),
		Now:          versionCreatedAt,
	}

	switch row.Status {
	case events.StatusReview:
		runs, err := e.api.reader.SucceededRuns(ctx, e.api.pool, row.TaskID)
		if err != nil {
			return nil, err
		}
		reviewed := events.CanonicalReviewedRun(runs)
		if reviewed == nil {
			return nil, nil
		}
		git, err := e.api.reader.GitResult(ctx, e.api.pool, reviewed.ID)
		if err != nil {
			return nil, err
		}
		input.Run = reviewed
		input.Git = git
	case events.StatusFailed, events.StatusBlocked, events.StatusCancelled, events.StatusDone:
		provenance, err := e.api.reader.Provenance(ctx, e.api.pool, row.TaskID, row.Status)
		if err != nil {
			return nil, err
		}
		if provenance != nil && provenance.RunID != nil {
			run, err := e.api.reader.Run(ctx, e.api.pool, *provenance.RunID)
			if err != nil {
				if !errors.Is(err, source.ErrNotFound) {
					return nil, err
				}
			} else {
				git, err := e.api.reader.GitResult(ctx, e.api.pool, run.ID)
				if err != nil {
					return nil, err
				}
				input.Run = run
				input.Git = git
			}
		}
	}

	normalized, ok, err := events.Normalize(input)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, nil
	}
	metadata := snapshotMetadataFromEvent(normalized)
	if normalized.EventType == events.TypeReviewReady {
		metadata.ReviewedRunID = normalized.RunID
	}
	return metadata, nil
}

// project reads and caches one project of the page.
func (e *SnapshotEnricher) project(ctx context.Context, projectID uuid.UUID) (*source.Project, error) {
	if project, ok := e.projects[projectID]; ok {
		return project, nil
	}
	project, err := e.api.reader.Project(ctx, e.api.pool, projectID)
	if err != nil {
		if !errors.Is(err, source.ErrNotFound) {
			return nil, err
		}
		// The event still carries project_id; an unknown project name stays
		// empty (ROUTE-005).
		project = &source.Project{ID: projectID}
	}
	e.projects[projectID] = project
	return project, nil
}

func snapshotMetadataFromRead(event *EventRead) *SnapshotMetadata {
	metadata := &SnapshotMetadata{
		EventID:         event.EventID,
		EventKey:        event.EventKey,
		EventType:       event.EventType,
		RunTaskRevision: event.RunTaskRevision,
		RunID:           event.RunID,
		Attempt:         event.Attempt,
		SourceCursor:    event.SourceCursor,
		BaseCommit:      event.BaseCommit,
		HeadCommit:      event.HeadCommit,
		ResultRef:       event.ResultRef,
		ProjectName:     event.ProjectName,
		CreatedAt:       event.CreatedAt,
	}
	if event.EventType == events.TypeReviewReady {
		metadata.ReviewedRunID = event.RunID
	}
	return metadata
}

func snapshotMetadataFromEvent(event *events.Event) *SnapshotMetadata {
	metadata := &SnapshotMetadata{
		EventID:         event.EventID,
		EventKey:        event.EventKey,
		EventType:       event.EventType,
		RunTaskRevision: event.RunTaskRevision,
		RunID:           event.RunID,
		Attempt:         event.Attempt,
		SourceCursor:    event.SourceCursor,
		BaseCommit:      event.BaseCommit,
		HeadCommit:      event.HeadCommit,
		ResultRef:       event.ResultRef,
		ProjectName:     event.ProjectName,
		CreatedAt:       event.CreatedAt,
	}
	if event.EventType == events.TypeReviewReady {
		metadata.ReviewedRunID = event.RunID
	}
	return metadata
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
