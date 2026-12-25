package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Operation names used as the request key scope.
const (
	OpTaskCreate      = "task.create"
	OpTaskUpdate      = "task.update"
	OpTaskClaim       = "task.claim"
	OpTaskComplete    = "task.complete"
	OpTaskFail        = "task.fail"
	OpTaskBlock       = "task.block"
	OpTaskRelease     = "task.release"
	OpTaskCancel      = "task.cancel"
	OpTaskResolve     = "task.resolve"
	OpTaskRequeue     = "task.requeue"
	OpTaskReview      = "task.review"
	OpTaskAdvanceBase = "task.advance_base"
	OpTaskSubtask     = "task.subtask"
	OpArtifactCreate  = "artifact.create"
	OpEventProgress   = "event.progress"
)

// Store is the PostgreSQL implementation of the idempotency store.
type Store struct {
	pool *pgxpool.Pool
}

// NewStore creates an idempotency store on the given pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool}
}

// Record is a stored idempotent response.
type Record struct {
	// Fingerprint is the canonical fingerprint of the original request.
	Fingerprint string
	// StatusCode is the stored HTTP status code, if any.
	StatusCode *int
	// Response is the stored response payload.
	Response json.RawMessage
	// Completed reports whether the domain mutation finished.
	Completed bool
}

// Reserve reserves a request key for the given fingerprint inside the given
// transaction.
//
// It returns a stored record when the key was already used with the same
// fingerprint: the caller MUST then replay the stored response and MUST NOT
// perform the domain mutation again. A different fingerprint or a different
// target resource yields an idempotency_conflict error.
//
// A nil record means the key was reserved by this call and the caller owns
// the domain mutation.
func (s *Store) Reserve(ctx context.Context, tx pgx.Tx, agentID domain.AgentID,
	operation string, key domain.RequestKey, fingerprint domain.RequestFingerprint,
	target domain.FingerprintTarget) (*Record, error) {

	// The insert is the reservation: the unique index on
	// (agent_id, operation, request_key) serializes concurrent requests
	// with the same key. The fingerprint of a new reservation is stored
	// immediately, so a concurrent retry sees the same fingerprint.
	tag, err := tx.Exec(ctx, `INSERT INTO idempotency_records
		(agent_id, operation, request_key, fingerprint, task_id, run_id, artifact_id)
		VALUES ($1, $2, $3, $4,
			NULLIF($5, '')::uuid, NULLIF($6, '')::uuid, NULLIF($7, '')::uuid)
		ON CONFLICT (agent_id, operation, request_key) DO NOTHING`,
		agentID, operation, key, fingerprint.String(),
		string(target.TaskID), string(target.RunID), string(target.ArtifactID))
	if err != nil {
		return nil, fmt.Errorf("idempotency: reserve: %w", err)
	}

	if tag.RowsAffected() == 1 {
		// The key was reserved by this call.
		return nil, nil
	}

	record, err := s.lookup(ctx, tx, agentID, operation, key)
	if err != nil {
		return nil, err
	}
	if record == nil {
		return nil, fmt.Errorf("idempotency: reservation vanished for key %q", key)
	}

	if record.Fingerprint != fingerprint.String() {
		return nil, domain.NewError(domain.CodeIdempotencyConflict,
			"request key %q was already used with a different request", key).
			WithDetail("request_key", string(key)).
			WithDetail("operation", operation)
	}

	return record, nil
}

// lookup reads the record of a request key.
func (s *Store) lookup(ctx context.Context, tx pgx.Tx, agentID domain.AgentID,
	operation string, key domain.RequestKey) (*Record, error) {

	var storedFingerprint *string
	var statusCode *int
	var response []byte

	err := tx.QueryRow(ctx, `SELECT fingerprint, status_code, response
		FROM idempotency_records
		WHERE agent_id = $1 AND operation = $2 AND request_key = $3`,
		agentID, operation, key).
		Scan(&storedFingerprint, &statusCode, &response)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("idempotency: lookup: %w", err)
	}

	return buildRecord(storedFingerprint, statusCode, response), nil
}

// Complete stores the response of a reserved request key.
//
// It MUST be called in the same transaction as the domain mutation.
func (s *Store) Complete(ctx context.Context, tx pgx.Tx, agentID domain.AgentID,
	operation string, key domain.RequestKey, statusCode int, response any) error {

	encoded, err := json.Marshal(response)
	if err != nil {
		return fmt.Errorf("idempotency: encode response: %w", err)
	}

	tag, err := tx.Exec(ctx, `UPDATE idempotency_records
		SET status_code = $4, response = $5
		WHERE agent_id = $1 AND operation = $2 AND request_key = $3`,
		agentID, operation, key, statusCode, encoded)
	if err != nil {
		return fmt.Errorf("idempotency: complete: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return fmt.Errorf("idempotency: reservation for key %q not found", key)
	}
	return nil
}

// Release removes a reservation when the domain mutation failed.
//
// The reservation is removed so that the client can retry the command with
// the same request key.
func (s *Store) Release(ctx context.Context, tx pgx.Tx, agentID domain.AgentID,
	operation string, key domain.RequestKey) error {

	_, err := tx.Exec(ctx, `DELETE FROM idempotency_records
		WHERE agent_id = $1 AND operation = $2 AND request_key = $3 AND response IS NULL`,
		agentID, operation, key)
	if err != nil {
		return fmt.Errorf("idempotency: release: %w", err)
	}
	return nil
}

// Lookup returns the stored response of a completed request key.
//
// It is used by transports that replay a response outside of a mutation
// transaction.
func (s *Store) Lookup(ctx context.Context, agentID domain.AgentID,
	operation string, key domain.RequestKey) (*Record, error) {

	var storedFingerprint *string
	var statusCode *int
	var response []byte

	err := s.pool.QueryRow(ctx, `SELECT fingerprint, status_code, response
		FROM idempotency_records
		WHERE agent_id = $1 AND operation = $2 AND request_key = $3`,
		agentID, operation, key).
		Scan(&storedFingerprint, &statusCode, &response)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("idempotency: lookup: %w", err)
	}
	return buildRecord(storedFingerprint, statusCode, response), nil
}

func buildRecord(storedFingerprint *string, statusCode *int, response []byte) *Record {
	record := &Record{StatusCode: statusCode}
	if storedFingerprint != nil {
		record.Fingerprint = *storedFingerprint
	}
	if len(response) > 0 {
		record.Response = json.RawMessage(response)
		record.Completed = true
	}
	return record
}

// IsUniqueViolation reports whether the error is a unique constraint
// violation.
func IsUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505"
	}
	return false
}
