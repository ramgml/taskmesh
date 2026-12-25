// Package comments implements the task comment commands (SPEC §9.4
// CMT-001..CMT-006).
//
// A comment is an immutable conversation message bound to one task. Creation
// requires the tasks:comment scope and project membership, locks the task
// row, validates that every optional link belongs to the same task, enforces
// the per-task cap and writes the comment, the metadata-only task.commented
// event and the idempotency record in one transaction. The comment body is
// never written to an event, an observer view/outbox or a log.
package comments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	"github.com/taskmesh/taskmesh/internal/store/postgres/commentstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
)

// Limits of the comment conversation (SPEC §9.4 CMT-005).
const (
	// MaxBodyBytes bounds the UTF-8 body of one comment.
	MaxBodyBytes = 16 * 1024
	// MaxPerTask bounds the number of comments stored for one task.
	MaxPerTask = 10000
	// DefaultPageLimit is the page size when the caller does not set one.
	DefaultPageLimit = 50
	// MaxPageLimit is the largest page a caller may request.
	MaxPageLimit = 100
)

// endpoint is the canonical fingerprint endpoint of the create operation.
// REST and MCP both call this service, so the fingerprint uses the REST
// route for both transports — exactly like task_review — and a retry with
// the same key and payload replays across transports (CMT-004).
const endpoint = "POST /v1/tasks/{id}/comments"

// Service is the comment application service.
type Service struct {
	pool     *pgxpool.Pool
	tasks    *taskstore.Repository
	comments *commentstore.Repository
	events   *eventstore.Repository
	idem     *postgres.Store
}

// NewService creates a comment service.
func NewService(pool *pgxpool.Pool) *Service {
	return &Service{
		pool:     pool,
		tasks:    taskstore.NewRepository(pool),
		comments: commentstore.NewRepository(pool),
		events:   eventstore.NewRepository(pool),
		idem:     postgres.NewStore(pool),
	}
}

// CreateRequest describes the creation of one comment.
type CreateRequest struct {
	// TaskID is the task the comment belongs to (authorization boundary).
	TaskID domain.TaskID
	// Body is the message text. It is untrusted input and is stored as sent.
	Body string
	// RunID optionally references a run of the same task.
	RunID *domain.RunID
	// ReviewID optionally references a review of the same task.
	ReviewID *domain.ReviewID
	// FindingID optionally references a finding of ReviewID; it requires
	// ReviewID.
	FindingID *domain.ReviewFindingID
	// RequestKey makes the command idempotent and is mandatory.
	RequestKey domain.RequestKey
}

// fingerprintPayload is the canonical payload of the create operation. It
// carries only client supplied fields: no server id, author or timestamp.
type fingerprintPayload struct {
	TaskID     domain.TaskID           `json:"task_id"`
	Body       string                  `json:"body"`
	RunID      *domain.RunID           `json:"run_id,omitempty"`
	ReviewID   *domain.ReviewID        `json:"review_id,omitempty"`
	FindingID  *domain.ReviewFindingID `json:"finding_id,omitempty"`
	RequestKey domain.RequestKey       `json:"request_key"`
}

// Create stores one immutable comment and its task.commented event.
//
// The request key is mandatory. A replay with the same key and payload —
// over REST or MCP — returns the stored comment without a second row or
// event; the same key with a different payload is an idempotency_conflict.
func (s *Service) Create(ctx context.Context, principal *auth.Principal,
	req CreateRequest) (domain.TaskComment, error) {

	if err := principal.RequireScope(domain.ScopeTasksComment); err != nil {
		return domain.TaskComment{}, err
	}
	if strings.TrimSpace(string(req.RequestKey)) == "" {
		return domain.TaskComment{}, domain.NewError(domain.CodeInvalidRequest,
			"request_key is required for a comment")
	}
	req.RequestKey = domain.RequestKey(strings.TrimSpace(string(req.RequestKey)))

	if err := validateBody(req.Body); err != nil {
		return domain.TaskComment{}, err
	}
	if req.FindingID != nil && req.ReviewID == nil {
		return domain.TaskComment{}, domain.NewError(domain.CodeInvalidRequest,
			"finding_id requires review_id")
	}

	normalized, err := normalizeLinks(req)
	if err != nil {
		return domain.TaskComment{}, err
	}
	req = normalized

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.TaskComment{}, fmt.Errorf("comments: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskComment,
		endpoint, domain.FingerprintTarget{TaskID: req.TaskID},
		fingerprintPayload{
			TaskID:     req.TaskID,
			Body:       req.Body,
			RunID:      req.RunID,
			ReviewID:   req.ReviewID,
			FindingID:  req.FindingID,
			RequestKey: req.RequestKey,
		})
	if err != nil {
		return domain.TaskComment{}, err
	}
	record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
		postgres.OpTaskComment, req.RequestKey, fingerprint,
		domain.FingerprintTarget{TaskID: req.TaskID})
	if err != nil {
		return domain.TaskComment{}, err
	}
	if record != nil {
		if !record.Completed {
			return domain.TaskComment{}, domain.NewError(domain.CodeIdempotencyConflict,
				"request key %q is already in progress", req.RequestKey)
		}
		var replayed domain.TaskComment
		if err := json.Unmarshal(record.Response, &replayed); err != nil {
			return domain.TaskComment{}, fmt.Errorf("comments: decode replayed comment: %w", err)
		}
		return replayed, nil
	}

	// The task row lock serializes the cap check and the insert against
	// concurrent comment creations of the same task (CMT-005).
	task, err := s.tasks.Lock(ctx, tx, req.TaskID)
	if err != nil {
		return domain.TaskComment{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return domain.TaskComment{}, err
	}

	if err := s.validateLinks(ctx, tx, task.ID, req); err != nil {
		return domain.TaskComment{}, err
	}

	count, err := s.comments.CountTx(ctx, tx, task.ID)
	if err != nil {
		return domain.TaskComment{}, err
	}
	if count >= MaxPerTask {
		return domain.TaskComment{}, domain.NewError(domain.CodeCommentsLimitReached,
			"the task already has the maximum of %d comments", MaxPerTask).
			WithDetail("task_id", string(task.ID)).
			WithDetail("limit", MaxPerTask)
	}

	stored, err := s.comments.Insert(ctx, tx, domain.TaskComment{
		ID:        domain.NewCommentID(),
		TaskID:    task.ID,
		AuthorID:  principal.AgentID,
		RunID:     req.RunID,
		ReviewID:  req.ReviewID,
		FindingID: req.FindingID,
		Body:      req.Body,
	})
	if err != nil {
		return domain.TaskComment{}, err
	}

	// Metadata-only event: ids and links, never the body (CMT-006).
	data := map[string]any{
		"comment_id": string(stored.ID),
		"task_id":    string(stored.TaskID),
		"run_id":     idOrNil(stored.RunID),
		"review_id":  idOrNil(stored.ReviewID),
		"finding_id": idOrNil(stored.FindingID),
	}
	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &stored.TaskID,
		AgentID: &stored.AuthorID,
		Type:    eventstore.TypeTaskCommented,
		Data:    data,
	}); err != nil {
		return domain.TaskComment{}, err
	}

	if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskComment,
		req.RequestKey, 201, stored); err != nil {
		return domain.TaskComment{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.TaskComment{}, fmt.Errorf("comments: commit: %w", err)
	}
	return stored, nil
}

// List returns one page of a task's comments, newest first.
//
// Reading requires tasks:read and project membership. An empty cursor reads
// from the newest comment; a zero limit selects DefaultPageLimit.
func (s *Service) List(ctx context.Context, principal *auth.Principal,
	taskID domain.TaskID, cursor string, limit int) (commentstore.Page, error) {

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return commentstore.Page{}, err
	}
	if limit == 0 {
		limit = DefaultPageLimit
	}
	if limit < 0 || limit > MaxPageLimit {
		return commentstore.Page{}, domain.NewError(domain.CodeInvalidRequest,
			"limit must be between 1 and %d", MaxPageLimit)
	}
	parsed, err := parseCursor(cursor)
	if err != nil {
		return commentstore.Page{}, err
	}

	task, err := s.tasks.Get(ctx, taskID)
	if err != nil {
		return commentstore.Page{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return commentstore.Page{}, err
	}

	return s.comments.List(ctx, task.ID, parsed, limit)
}

// validateBody enforces the body limits before any fingerprint or storage
// work: a whitespace-only body is invalid_request, a body over MaxBodyBytes
// UTF-8 bytes is payload_too_large.
func validateBody(body string) error {
	if strings.TrimSpace(body) == "" {
		return domain.NewError(domain.CodeInvalidRequest,
			"body must not be empty")
	}
	if len(body) > MaxBodyBytes {
		return domain.NewError(domain.CodePayloadTooLarge,
			"body exceeds the limit of %d bytes", MaxBodyBytes).
			WithDetail("limit", MaxBodyBytes).
			WithDetail("size", len(body))
	}
	return nil
}

// normalizeLinks parses and normalizes the optional links, so the same link
// sent with different UUID casing fingerprints identically on both
// transports.
func normalizeLinks(req CreateRequest) (CreateRequest, error) {
	if req.RunID != nil {
		parsed, err := domain.ParseRunID(string(*req.RunID))
		if err != nil {
			return CreateRequest{}, domain.NewError(domain.CodeInvalidRequest,
				"run_id is not a valid run identifier")
		}
		req.RunID = &parsed
	}
	if req.ReviewID != nil {
		parsed, err := domain.ParseReviewID(string(*req.ReviewID))
		if err != nil {
			return CreateRequest{}, domain.NewError(domain.CodeInvalidRequest,
				"review_id is not a valid review identifier")
		}
		req.ReviewID = &parsed
	}
	if req.FindingID != nil {
		parsed, err := domain.ParseReviewFindingID(string(*req.FindingID))
		if err != nil {
			return CreateRequest{}, domain.NewError(domain.CodeInvalidRequest,
				"finding_id is not a valid finding identifier")
		}
		req.FindingID = &parsed
	}
	return req, nil
}

// validateLinks proves inside the transaction (under the task lock) that a
// referenced run, review and finding belong to the same task. A missing or
// foreign link yields the same invalid_request, so the answer never reveals
// whether the linked row exists in another task (CMT-002).
func (s *Service) validateLinks(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID, req CreateRequest) error {

	if req.RunID != nil {
		var owner domain.TaskID
		err := tx.QueryRow(ctx,
			`SELECT task_id FROM task_runs WHERE id = $1`, *req.RunID).Scan(&owner)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && owner != taskID) {
			return domain.NewError(domain.CodeInvalidRequest,
				"run_id does not belong to the task")
		}
		if err != nil {
			return fmt.Errorf("comments: read run link: %w", err)
		}
	}
	if req.ReviewID != nil {
		var owner domain.TaskID
		err := tx.QueryRow(ctx,
			`SELECT task_id FROM task_reviews WHERE id = $1`, *req.ReviewID).Scan(&owner)
		if errors.Is(err, pgx.ErrNoRows) || (err == nil && owner != taskID) {
			return domain.NewError(domain.CodeInvalidRequest,
				"review_id does not belong to the task")
		}
		if err != nil {
			return fmt.Errorf("comments: read review link: %w", err)
		}
	}
	if req.FindingID != nil {
		var found bool
		err := tx.QueryRow(ctx,
			`SELECT EXISTS(SELECT 1 FROM review_findings
			 WHERE review_id = $1 AND finding_id = $2)`,
			*req.ReviewID, *req.FindingID).Scan(&found)
		if err != nil {
			return fmt.Errorf("comments: read finding link: %w", err)
		}
		if !found {
			return domain.NewError(domain.CodeInvalidRequest,
				"finding_id does not belong to the review")
		}
	}
	return nil
}

// parseCursor decodes an optional opaque cursor.
func parseCursor(value string) (*postgres.Cursor, error) {
	if strings.TrimSpace(value) == "" {
		return nil, nil
	}
	parsed, err := postgres.ParseCursor(value)
	if err != nil {
		return nil, domain.NewError(domain.CodeInvalidRequest,
			"cursor is invalid")
	}
	return &parsed, nil
}

// idOrNil renders an optional identifier for the event metadata: the string
// value, or nil so the field is JSON null.
func idOrNil[T ~string](id *T) any {
	if id == nil {
		return nil
	}
	return string(*id)
}
