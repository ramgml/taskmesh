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
	"strings"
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
	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated)
	if err != nil {
		return domain.Task{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskCancelled,
		Data: map[string]any{
			"reason":   req.Reason,
			"revision": updated.Revision,
			"status":   string(updated.Status),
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

	run, err := s.runs.GetTx(ctx, tx, req.RunID)
	if err != nil {
		return ReviewResult{}, err
	}
	if run.TaskID != task.ID {
		return ReviewResult{}, domain.NewError(domain.CodeInvalidRequest,
			"the run does not belong to the task")
	}
	if req.TaskRevision != 0 && req.TaskRevision != task.Revision {
		return ReviewResult{}, domain.NewError(domain.CodeInvalidState,
			"the review does not match the current revision of the task").
			WithDetail("current_revision", task.Revision).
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
		TaskRevision: task.Revision,
		HeadCommit:   expectedHead,
		ReviewerID:   principal.AgentID,
		Decision:     req.Decision,
		Summary:      req.Summary,
		Findings:     req.Findings,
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

	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated)
	if err != nil {
		return ReviewResult{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskReviewed,
		Data: map[string]any{
			"decision":  string(req.Decision),
			"review_id": string(stored.ID),
			"head":      expectedHead,
			"revision":  updated.Revision,
			"status":    string(updated.Status),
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
	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated)
	if err != nil {
		return domain.Task{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskResolved,
		Data: map[string]any{
			"decision": req.Decision,
			"revision": updated.Revision,
			"status":   string(updated.Status),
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
	if req.AdditionalAttempts > 0 {
		updated.MaxAttempts = task.MaxAttempts + req.AdditionalAttempts
	}
	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated)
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

// AdvanceBaseRequest describes the explicit operator command that moves the
// base commit of a task to the salvaged head of a failed run (SPEC §26 GIT-002).
type AdvanceBaseRequest struct {
	// TaskID is the task whose base commit changes.
	TaskID domain.TaskID
	// RunID is the failed run with the salvaged head.
	RunID domain.RunID
	// ExpectedRevision is the revision the operator has read.
	ExpectedRevision int64
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
	// SkipFetchCheck skips the source remote fetch check for offline use.
	SkipFetchCheck bool
	// DryRun validates the command without changing the task.
	DryRun bool
}

// AdvanceBaseResult is the outcome of an explicit base commit advance.
type AdvanceBaseResult struct {
	// Task is the task after the command (unchanged on a dry run).
	Task domain.Task `json:"task"`
	// RunID is the run whose salvaged head becomes the base commit.
	RunID domain.RunID `json:"run_id"`
	// OldBaseCommit is the base commit before the command.
	OldBaseCommit string `json:"old_base_commit"`
	// NewBaseCommit is the salvaged head that becomes the base commit.
	NewBaseCommit string `json:"new_base_commit"`
	// DryRun reports that nothing was changed.
	DryRun bool `json:"dry_run"`
}

// AdvanceBase moves the base commit of a task to the salvaged head of a
// failed run.
//
// The command is the explicit, validated and auditable way to continue from
// the work of a failed run (SPEC §26 GIT-002, GIT-011). It does not change
// the status, the run, the failure budget or the ordinary PATCH behavior:
// the task keeps its state and only gets a new revision with a new base
// commit. A running or review task is rejected with invalid_state, because a
// new base must never silently change the work under review.
func (s *Service) AdvanceBase(ctx context.Context, principal *auth.Principal,
	req AdvanceBaseRequest) (AdvanceBaseResult, error) {

	if err := principal.RequireScope(domain.ScopeAdministration); err != nil {
		return AdvanceBaseResult{}, err
	}
	if req.ExpectedRevision <= 0 {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
			"expected_revision is required")
	}
	requestKey := strings.TrimSpace(string(req.RequestKey))
	if requestKey == "" || len(requestKey) > 200 {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
			"request_key is required and must not exceed 200 characters")
	}
	taskID, err := domain.ParseTaskID(string(req.TaskID))
	if err != nil {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
			"task_id must be a valid identifier")
	}
	runID, err := domain.ParseRunID(string(req.RunID))
	if err != nil {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
			"run_id must be a valid identifier")
	}
	req.TaskID = taskID
	req.RunID = runID

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return AdvanceBaseResult{}, fmt.Errorf("commands: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if !req.DryRun {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskAdvanceBase,
			"taskmesh-admin advance-base",
			domain.FingerprintTarget{TaskID: req.TaskID, RunID: req.RunID}, req)
		if err != nil {
			return AdvanceBaseResult{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskAdvanceBase, req.RequestKey, fingerprint,
			domain.FingerprintTarget{TaskID: req.TaskID, RunID: req.RunID})
		if err != nil {
			return AdvanceBaseResult{}, err
		}
		if record != nil {
			if !record.Completed {
				return AdvanceBaseResult{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed AdvanceBaseResult
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return AdvanceBaseResult{}, fmt.Errorf("commands: decode replayed advance-base: %w", err)
			}
			return replayed, nil
		}
	}

	task, err := s.tasks.Lock(ctx, tx, req.TaskID)
	if err != nil {
		return AdvanceBaseResult{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return AdvanceBaseResult{}, err
	}
	if task.Status == domain.TaskStatusRunning || task.Status == domain.TaskStatusReview {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidState,
			"the task is %s and its base commit cannot be advanced", task.Status).
			WithDetail("status", string(task.Status))
	}
	if task.Revision != req.ExpectedRevision {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeRevisionConflict,
			"task %s has revision %d, expected %d",
			task.ID, task.Revision, req.ExpectedRevision).
			WithDetail("current_revision", task.Revision).
			WithDetail("expected_revision", req.ExpectedRevision)
	}

	run, err := s.runs.Lock(ctx, tx, req.RunID)
	if err != nil {
		return AdvanceBaseResult{}, err
	}
	if run.TaskID != task.ID {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
			"the run does not belong to the task").
			WithDetail("task_id", string(task.ID)).
			WithDetail("run_id", string(run.ID)).
			WithDetail("run_task_id", string(run.TaskID))
	}
	if run.Salvaged == nil || strings.TrimSpace(run.Salvaged.HeadCommit) == "" {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
			"the run has no salvaged head").
			WithDetail("run_id", string(run.ID))
	}
	newBase := run.Salvaged.HeadCommit
	if !githandoff.IsFullSHA(newBase) {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
			"the salvaged head must be a full commit SHA").
			WithDetail("run_id", string(run.ID)).
			WithDetail("head_commit", newBase)
	}
	if newBase == task.BaseCommit {
		return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
			"the salvaged head is already the base commit of the task").
			WithDetail("base_commit", task.BaseCommit)
	}

	// The new base becomes the start of the next run, so the commit has to
	// be fetchable from the source remote. The check is skipped when the
	// run has no source remote or the operator is offline.
	sourceRemote := ""
	if run.GitHandoff != nil {
		sourceRemote = strings.TrimSpace(run.GitHandoff.SourceRemote)
	}
	if !req.SkipFetchCheck && sourceRemote != "" {
		if err := githandoff.FetchCommit(ctx, sourceRemote, newBase); err != nil {
			return AdvanceBaseResult{}, domain.NewError(domain.CodeInvalidRequest,
				"the salvaged head cannot be fetched from the source remote; use --skip-fetch-check for an offline check").
				WithDetail("head_commit", newBase).
				WithDetail("source_remote", sourceRemote).
				WithDetail("fetch_error", err.Error())
		}
	}

	oldBase := task.BaseCommit
	result := AdvanceBaseResult{
		Task:          task,
		RunID:         run.ID,
		OldBaseCommit: oldBase,
		NewBaseCommit: newBase,
		DryRun:        req.DryRun,
	}
	if req.DryRun {
		// The transaction is rolled back by the deferred rollback: a dry
		// run never changes the task, writes an event or reserves a key.
		return result, nil
	}

	updated := task
	updated.BaseCommit = newBase
	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated)
	if err != nil {
		return AdvanceBaseResult{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskBaseAdvanced,
		Data: map[string]any{
			"run_id":          string(run.ID),
			"old_base_commit": oldBase,
			"new_base_commit": newBase,
			"operator":        string(principal.AgentID),
			"operator_name":   principal.Name,
			"revision":        updated.Revision,
		},
	}); err != nil {
		return AdvanceBaseResult{}, err
	}

	result.Task = updated
	if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskAdvanceBase,
		req.RequestKey, 200, result); err != nil {
		return AdvanceBaseResult{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return AdvanceBaseResult{}, fmt.Errorf("commands: commit: %w", err)
	}
	return result, nil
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
