// Package commands implements the task level commands that are not bound to
// a running attempt: cancel, review, resolve and the administrative
// requeue.
//
// Every command locks the task row, verifies the state of the task, writes
// the audit event and the idempotency record in one transaction, and calls
// the dependency propagation service instead of changing the dependents
// itself (SPEC §11.4, §11.5, §26.2).
package commands

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
	"github.com/taskmesh/taskmesh/internal/service/locks"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/reviewstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/runstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
)

// Service is the command service.
type Service struct {
	pool       *pgxpool.Pool
	tasks      *taskstore.Repository
	runs       *runstore.Repository
	events     *eventstore.Repository
	reviews    *reviewstore.Repository
	idem       *postgres.Store
	locks      *locks.Manager
	git        *githandoff.Service
	propagator *tasks.Propagator
}

// NewService creates a command service.
func NewService(pool *pgxpool.Pool) *Service {
	return &Service{
		pool:       pool,
		tasks:      taskstore.NewRepository(pool),
		runs:       runstore.NewRepository(pool),
		events:     eventstore.NewRepository(pool),
		reviews:    reviewstore.NewRepository(pool),
		idem:       postgres.NewStore(pool),
		locks:      locks.NewManager(pool),
		git:        githandoff.NewService(pool),
		propagator: tasks.NewPropagator(pool),
	}
}

// CancelRequest describes the cancellation of a task.
type CancelRequest struct {
	// TaskID is the cancelled task.
	TaskID domain.TaskID
	// Reason explains the cancellation.
	Reason string
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Cancel cancels a task and its current run.
//
// The run of the task is closed and its locks are released in the same
// transaction, and the dependents of the task are blocked (SPEC §11.3).
func (s *Service) Cancel(ctx context.Context, principal *auth.Principal,
	req CancelRequest) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return domain.Task{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Task{}, fmt.Errorf("commands: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskCancel,
			"POST /v1/tasks/{id}/cancel",
			domain.FingerprintTarget{TaskID: req.TaskID}, req)
		if err != nil {
			return domain.Task{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskCancel, req.RequestKey, fingerprint,
			domain.FingerprintTarget{TaskID: req.TaskID})
		if err != nil {
			return domain.Task{}, err
		}
		if record != nil {
			if !record.Completed {
				return domain.Task{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed domain.Task
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return domain.Task{}, fmt.Errorf("commands: decode replayed cancel: %w", err)
			}
			return replayed, nil
		}
	}

	task, err := s.tasks.Lock(ctx, tx, req.TaskID)
	if err != nil {
		return domain.Task{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return domain.Task{}, err
	}
	if task.Status.IsTerminal() {
		return domain.Task{}, domain.NewError(domain.CodeInvalidState,
			"the task is %s and cannot be cancelled", task.Status).
			WithDetail("status", string(task.Status))
	}

	if task.CurrentRunID != nil {
		run, err := s.runs.GetTx(ctx, tx, *task.CurrentRunID)
		if err == nil && run.Status == domain.RunStatusActive {
			if _, err := s.runs.SetStatus(ctx, tx, run.ID,
				[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusCancelled, true); err != nil {
				return domain.Task{}, err
			}
			if err := s.locks.ReleaseRun(ctx, tx, run.ID); err != nil {
				return domain.Task{}, err
			}
		}
	}

	updated := task
	updated.Status = domain.TaskStatusCancelled
	updated.CurrentRunID = nil
	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated, taskstore.LifecycleOnly)
	if err != nil {
		return domain.Task{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskCancelled,
		Data: map[string]any{
			"reason":           req.Reason,
			"revision":         updated.Revision,
			"content_revision": updated.ContentRevision,
			"status":           string(updated.Status),
		},
	}); err != nil {
		return domain.Task{}, err
	}

	if err := s.propagator.Propagate(ctx, tx, updated.ID, domain.TaskStatusCancelled); err != nil {
		return domain.Task{}, err
	}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskCancel,
			req.RequestKey, 200, updated); err != nil {
			return domain.Task{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Task{}, fmt.Errorf("commands: commit: %w", err)
	}
	return updated, nil
}

// ReviewRequest describes a review of a result.
type ReviewRequest struct {
	// TaskID is the reviewed task.
	TaskID domain.TaskID
	// RunID is the reviewed run.
	RunID domain.RunID
	// TaskRevision is the revision the reviewer checked.
	TaskRevision int64
	// HeadCommit is the checked Git result.
	HeadCommit string
	// Decision is the decision of the reviewer.
	Decision domain.ReviewDecision
	// Summary explains the decision.
	Summary string
	// Findings are the structured remarks of the reviewer.
	Findings []domain.ReviewFinding
	// ResolvedFindingIDs are the findings of the latest previous
	// changes_requested review of the same task that this review closes
	// (SPEC FIND-014). The omitempty tag keeps the idempotency
	// fingerprint of a review without resolved ids unchanged.
	ResolvedFindingIDs []domain.ReviewFindingID `json:"resolved_finding_ids,omitempty"`
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// ReviewResult is the outcome of a review.
type ReviewResult struct {
	// Task is the task after the review.
	Task domain.Task `json:"task"`
	// Review is the stored review record.
	Review domain.Review `json:"review"`
}

// Review stores a review record and applies its decision.
//
// The approval moves the task to done, the changes requested move it back to
// ready and remember the preference of the reviewed agent. Neither decision
// allocates a run: the rework starts with an ordinary claim
// (SPEC §26 REWORK-001, REWORK-002).
func (s *Service) Review(ctx context.Context, principal *auth.Principal,
	req ReviewRequest) (ReviewResult, error) {

	if err := principal.RequireScope(domain.ScopeReview); err != nil {
		return ReviewResult{}, err
	}
	if req.Decision != domain.ReviewDecisionApproved &&
		req.Decision != domain.ReviewDecisionChangesRequested {
		return ReviewResult{}, domain.NewError(domain.CodeInvalidRequest,
			"unknown review decision %q", req.Decision)
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ReviewResult{}, fmt.Errorf("commands: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskReview,
			"POST /v1/tasks/{id}/review",
			domain.FingerprintTarget{TaskID: req.TaskID, RunID: req.RunID}, req)
		if err != nil {
			return ReviewResult{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskReview, req.RequestKey, fingerprint,
			domain.FingerprintTarget{TaskID: req.TaskID, RunID: req.RunID})
		if err != nil {
			return ReviewResult{}, err
		}
		if record != nil {
			if !record.Completed {
				return ReviewResult{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed ReviewResult
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return ReviewResult{}, fmt.Errorf("commands: decode replayed review: %w", err)
			}
			if replayed.Review.ResolvedFindingIDs == nil {
				replayed.Review.ResolvedFindingIDs = []domain.ReviewFindingID{}
			}
			return replayed, nil
		}
	}

	task, err := s.tasks.Lock(ctx, tx, req.TaskID)
	if err != nil {
		return ReviewResult{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return ReviewResult{}, err
	}
	if task.Status != domain.TaskStatusReview {
		return ReviewResult{}, domain.NewError(domain.CodeInvalidState,
			"the task is %s and cannot be reviewed", task.Status).
			WithDetail("status", string(task.Status))
	}

	if err := s.validateResolvedFindingIDs(ctx, tx, task.ID, req.ResolvedFindingIDs); err != nil {
		return ReviewResult{}, err
	}

	run, err := s.runs.GetTx(ctx, tx, req.RunID)
	if err != nil {
		return ReviewResult{}, err
	}
	if run.TaskID != task.ID {
		return ReviewResult{}, domain.NewError(domain.CodeInvalidRequest,
			"the run does not belong to the task")
	}
	// The reported task_revision is a content token: it must match both
	// the content revision captured by the reviewed run and the current
	// content revision of the task. The lifecycle revision is not
	// accepted here; ownership and state are enforced by the locked task
	// and run above.
	if req.TaskRevision != 0 && req.TaskRevision != run.TaskRevision {
		return ReviewResult{}, domain.NewError(domain.CodeInvalidState,
			"the review does not match the content revision of the reviewed run").
			WithDetail("run_task_revision", run.TaskRevision).
			WithDetail("current_content_revision", task.ContentRevision).
			WithDetail("reported_revision", req.TaskRevision)
	}
	if req.TaskRevision != 0 && req.TaskRevision != task.ContentRevision {
		return ReviewResult{}, domain.NewError(domain.CodeInvalidState,
			"the review does not match the current content revision of the task").
			WithDetail("run_task_revision", run.TaskRevision).
			WithDetail("current_content_revision", task.ContentRevision).
			WithDetail("reported_revision", req.TaskRevision)
	}

	// The reviewer checks the reported head commit. The server cannot prove
	// the ancestry, but it can refuse a head commit that differs from the
	// reported one (SPEC §26 GIT-003).
	expectedHead, err := s.headCommitOf(ctx, tx, run)
	if err != nil {
		return ReviewResult{}, err
	}
	if req.HeadCommit != "" && expectedHead != "" && req.HeadCommit != expectedHead {
		return ReviewResult{}, domain.NewError(domain.CodeGitHeadMismatch,
			"the reviewed head commit does not match the reported result").
			WithDetail("expected_head_commit", expectedHead).
			WithDetail("reported_head_commit", req.HeadCommit)
	}

	review := domain.Review{
		ID:           domain.NewReviewID(),
		TaskID:       task.ID,
		RunID:        run.ID,
		TaskRevision: run.TaskRevision,
		HeadCommit:   expectedHead,
		ReviewerID:   principal.AgentID,
		Decision:     req.Decision,
		Summary:      req.Summary,
		Findings:     req.Findings,
		// ResolvedFindingIDs was validated against the latest previous
		// changes_requested review above and is stored as supplied.
		ResolvedFindingIDs: req.ResolvedFindingIDs,
	}
	stored, err := s.reviews.Save(ctx, tx, review)
	if err != nil {
		return ReviewResult{}, err
	}

	updated := task
	if req.Decision == domain.ReviewDecisionApproved {
		updated.Status = domain.TaskStatusDone
	} else {
		updated.Status = domain.TaskStatusReady
		updated.AssignmentPolicy = domain.AssignmentPolicyPreferOriginal
		preferred := run.AgentID
		updated.PreferredAgentID = &preferred
		deadline := time.Now().UTC().Add(githandoff.DefaultPreferredWindow)
		updated.PreferredUntil = &deadline
		if expectedHead != "" {
			updated.BaseCommit = expectedHead
		}
	}
	updated.CurrentRunID = nil

	// A review decision is a lifecycle transition: it never changes the
	// content identity, even for changes_requested, which rewrites the
	// assignment preference and the continuation base commit. Those are
	// rework bookkeeping, not a new content version; a content change
	// stays an explicit PATCH before the next claim.
	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated, taskstore.LifecycleOnly)
	if err != nil {
		return ReviewResult{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskReviewed,
		Data: map[string]any{
			"phase":            "decision",
			"task_id":          string(stored.TaskID),
			"task_revision":    stored.TaskRevision,
			"summary":          stored.Summary,
			"findings":         stored.Findings,
			"head_commit":      stored.HeadCommit,
			"decision":         string(req.Decision),
			"review_id":        string(stored.ID),
			"head":             expectedHead,
			"revision":         updated.Revision,
			"content_revision": stored.TaskRevision,
			"status":           string(updated.Status),
		},
	}); err != nil {
		return ReviewResult{}, err
	}

	if req.Decision == domain.ReviewDecisionApproved {
		if err := s.propagator.Propagate(ctx, tx, updated.ID, domain.TaskStatusDone); err != nil {
			return ReviewResult{}, err
		}
	}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskReview,
			req.RequestKey, 200, ReviewResult{Task: updated, Review: stored}); err != nil {
			return ReviewResult{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return ReviewResult{}, fmt.Errorf("commands: commit: %w", err)
	}
	return ReviewResult{Task: updated, Review: stored}, nil
}

// validateResolvedFindingIDs checks the resolved finding ids of a review
// against the latest previous changes_requested review of the same task,
// inside the review transaction (SPEC FIND-014). An empty list keeps the
// previous behaviour and needs no previous review. A non-empty list
// requires such a review, every id must belong to its findings, and
// duplicates are rejected.
func (s *Service) validateResolvedFindingIDs(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID, ids []domain.ReviewFindingID) error {

	if len(ids) == 0 {
		return nil
	}
	seen := make(map[domain.ReviewFindingID]bool, len(ids))
	for _, id := range ids {
		if seen[id] {
			return domain.NewError(domain.CodeInvalidRequest,
				"resolved_finding_ids contains the finding %q more than once", id).
				WithDetail("finding_id", string(id))
		}
		seen[id] = true
	}

	reviews, err := s.reviews.ByTaskTx(ctx, tx, taskID)
	if err != nil {
		return err
	}
	var previous *domain.Review
	for i := range reviews {
		if reviews[i].Decision == domain.ReviewDecisionChangesRequested {
			previous = &reviews[i]
			break
		}
	}
	if previous == nil {
		return domain.NewError(domain.CodeInvalidRequest,
			"resolved_finding_ids requires a previous changes_requested review of the same task").
			WithDetail("finding_id", string(ids[0]))
	}
	known := make(map[domain.ReviewFindingID]bool, len(previous.Findings))
	for _, finding := range previous.Findings {
		known[finding.ID] = true
	}
	for _, id := range ids {
		if !known[id] {
			return domain.NewError(domain.CodeInvalidRequest,
				"resolved finding %q does not belong to the latest previous changes_requested review", id).
				WithDetail("finding_id", string(id)).
				WithDetail("previous_review_id", string(previous.ID))
		}
	}
	return nil
}

// ResolveRequest describes the resolution of a blocked task.
type ResolveRequest struct {
	// TaskID is the resolved task.
	TaskID domain.TaskID
	// Decision explains the resolution.
	Decision string
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Resolve releases the operator hold of a blocked task.
//
// The task returns to pending or ready depending on its dependencies. A
// dependency that failed or was cancelled keeps the task blocked until the
// operator requeues the dependency (SPEC §11.4).
func (s *Service) Resolve(ctx context.Context, principal *auth.Principal,
	req ResolveRequest) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeReview); err != nil {
		return domain.Task{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Task{}, fmt.Errorf("commands: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskResolve,
			"POST /v1/tasks/{id}/resolve",
			domain.FingerprintTarget{TaskID: req.TaskID}, req)
		if err != nil {
			return domain.Task{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskResolve, req.RequestKey, fingerprint,
			domain.FingerprintTarget{TaskID: req.TaskID})
		if err != nil {
			return domain.Task{}, err
		}
		if record != nil {
			if !record.Completed {
				return domain.Task{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed domain.Task
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return domain.Task{}, fmt.Errorf("commands: decode replayed resolve: %w", err)
			}
			return replayed, nil
		}
	}

	task, err := s.tasks.Lock(ctx, tx, req.TaskID)
	if err != nil {
		return domain.Task{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return domain.Task{}, err
	}
	if task.Status != domain.TaskStatusBlocked {
		return domain.Task{}, domain.NewError(domain.CodeInvalidState,
			"the task is %s and cannot be resolved", task.Status).
			WithDetail("status", string(task.Status))
	}

	status, err := s.statusAfterResolve(ctx, tx, task)
	if err != nil {
		return domain.Task{}, err
	}

	updated := task
	updated.Status = status
	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated, taskstore.LifecycleOnly)
	if err != nil {
		return domain.Task{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskResolved,
		Data: map[string]any{
			"decision":         req.Decision,
			"revision":         updated.Revision,
			"content_revision": updated.ContentRevision,
			"status":           string(updated.Status),
		},
	}); err != nil {
		return domain.Task{}, err
	}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskResolve,
			req.RequestKey, 200, updated); err != nil {
			return domain.Task{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Task{}, fmt.Errorf("commands: commit: %w", err)
	}
	return updated, nil
}

// RequeueRequest describes the administrative requeue of a task.
type RequeueRequest struct {
	// TaskID is the requeued task.
	TaskID domain.TaskID
	// AdditionalAttempts increases the failure budget of the task.
	AdditionalAttempts int
	// Reason explains the requeue.
	Reason string
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Requeue returns a failed, cancelled or blocked task to the queue.
//
// The requeue closes the current run, releases the locks and invalidates the
// fencing token. It never resets the history of the runs
// (SPEC §11.5).
func (s *Service) Requeue(ctx context.Context, principal *auth.Principal,
	req RequeueRequest) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeAdministration); err != nil {
		return domain.Task{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Task{}, fmt.Errorf("commands: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskRequeue,
			"POST /v1/tasks/{id}/requeue",
			domain.FingerprintTarget{TaskID: req.TaskID}, req)
		if err != nil {
			return domain.Task{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskRequeue, req.RequestKey, fingerprint,
			domain.FingerprintTarget{TaskID: req.TaskID})
		if err != nil {
			return domain.Task{}, err
		}
		if record != nil {
			if !record.Completed {
				return domain.Task{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed domain.Task
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return domain.Task{}, fmt.Errorf("commands: decode replayed requeue: %w", err)
			}
			return replayed, nil
		}
	}

	task, err := s.tasks.Lock(ctx, tx, req.TaskID)
	if err != nil {
		return domain.Task{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return domain.Task{}, err
	}
	switch task.Status {
	case domain.TaskStatusFailed, domain.TaskStatusCancelled, domain.TaskStatusBlocked:
	default:
		return domain.Task{}, domain.NewError(domain.CodeInvalidState,
			"the task is %s and cannot be requeued", task.Status).
			WithDetail("status", string(task.Status))
	}

	// An exhausted budget needs an explicit increase. The budget itself
	// is never reset: the history of the attempts stays visible.
	if task.FailedAttempts >= task.MaxAttempts {
		if req.AdditionalAttempts <= 0 {
			return domain.Task{}, domain.NewError(domain.CodeAttemptsExhausted,
				"the task exhausted its attempt budget, additional attempts are required").
				WithDetail("failed_attempts", task.FailedAttempts).
				WithDetail("max_attempts", task.MaxAttempts)
		}
		if task.MaxAttempts+req.AdditionalAttempts <= task.FailedAttempts {
			return domain.Task{}, domain.NewError(domain.CodeAttemptsExhausted,
				"the additional attempts must make the budget positive").
				WithDetail("failed_attempts", task.FailedAttempts).
				WithDetail("max_attempts", task.MaxAttempts+req.AdditionalAttempts)
		}
	}

	if task.CurrentRunID != nil {
		run, err := s.runs.GetTx(ctx, tx, *task.CurrentRunID)
		if err == nil && run.Status == domain.RunStatusActive {
			if _, err := s.runs.SetStatus(ctx, tx, run.ID,
				[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusCancelled, true); err != nil {
				return domain.Task{}, err
			}
			if err := s.locks.ReleaseRun(ctx, tx, run.ID); err != nil {
				return domain.Task{}, err
			}
		}
	}

	status, err := s.statusAfterResolve(ctx, tx, task)
	if err != nil {
		return domain.Task{}, err
	}

	updated := task
	updated.Status = status
	updated.CurrentRunID = nil
	// additional_attempts changes max_attempts, an execution-contract
	// (content) field, so a requeue that raises the budget is a content
	// change; a plain requeue is lifecycle-only.
	intent := taskstore.LifecycleOnly
	if req.AdditionalAttempts > 0 {
		updated.MaxAttempts = task.MaxAttempts + req.AdditionalAttempts
		intent = taskstore.ContentChange
	}
	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated, intent)
	if err != nil {
		return domain.Task{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskRequeued,
		Data: map[string]any{
			"reason":              req.Reason,
			"revision":            updated.Revision,
			"content_revision":    updated.ContentRevision,
			"status":              string(updated.Status),
			"additional_attempts": req.AdditionalAttempts,
		},
	}); err != nil {
		return domain.Task{}, err
	}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskRequeue,
			req.RequestKey, 200, updated); err != nil {
			return domain.Task{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Task{}, fmt.Errorf("commands: commit: %w", err)
	}
	return updated, nil
}

// statusAfterResolve computes the status of a task after a resolve or a
// requeue.
func (s *Service) statusAfterResolve(ctx context.Context, tx pgx.Tx,
	task domain.Task) (domain.TaskStatus, error) {

	rows, err := tx.Query(ctx,
		`SELECT t.status FROM task_dependencies d
		 JOIN tasks t ON t.id = d.depends_on_id
		 WHERE d.task_id = $1`, task.ID)
	if err != nil {
		return "", fmt.Errorf("commands: read dependencies: %w", err)
	}
	defer rows.Close()

	allDone := true
	for rows.Next() {
		var status domain.TaskStatus
		if err := rows.Scan(&status); err != nil {
			return "", fmt.Errorf("commands: scan dependency status: %w", err)
		}
		switch status {
		case domain.TaskStatusDone:
		case domain.TaskStatusFailed, domain.TaskStatusCancelled:
			return "", domain.NewError(domain.CodeDependenciesUnsat,
				"a dependency of the task failed or was cancelled").
				WithDetail("dependency_status", string(status))
		default:
			allDone = false
		}
	}
	if err := rows.Err(); err != nil {
		return "", fmt.Errorf("commands: iterate dependencies: %w", err)
	}
	if allDone {
		return domain.TaskStatusReady, nil
	}
	return domain.TaskStatusPending, nil
}

// headCommitOf returns the head commit reported by a run.
func (s *Service) headCommitOf(ctx context.Context, tx pgx.Tx,
	run domain.Run) (string, error) {

	if run.Result != nil && run.Result.Git != nil {
		return run.Result.Git.HeadCommit, nil
	}

	var head *string
	err := tx.QueryRow(ctx,
		`SELECT head_commit FROM run_git_results WHERE run_id = $1`, run.ID).Scan(&head)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("commands: read head commit: %w", err)
	}
	if head == nil {
		return "", nil
	}
	return *head, nil
}
