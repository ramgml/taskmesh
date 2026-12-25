package runs

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
)

// Backoff parameters of a retryable failure.
const (
	// BaseBackoff is the delay before the first retry.
	BaseBackoff = 5 * time.Second
	// MaxBackoff bounds the delay before a retry.
	MaxBackoff = 5 * time.Minute
	// BackoffJitter is the maximum share of the delay that the jitter adds.
	BackoffJitter = 0.5
)

// CompleteRequest describes the completion of a run.
type CompleteRequest struct {
	// RunID is the completed run.
	RunID domain.RunID
	// FencingToken is the token of the run.
	FencingToken domain.FencingToken
	// Result is the reported outcome.
	Result domain.RunResult
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// TerminalResult is the outcome of a terminal command.
type TerminalResult struct {
	// Run is the terminal run.
	Run domain.Run `json:"run"`
	// Task is the task after the transition.
	Task domain.Task `json:"task"`
	// Status is the new status of the task.
	Status domain.TaskStatus `json:"status"`
}

// Complete finishes a run with a result.
//
// The command validates the artifacts and the Git result of the run, writes
// the result, releases the locks of the run and moves the task to done or to
// review. Everything happens in one transaction (SPEC §19 RESULT-001).
func (s *Service) Complete(ctx context.Context, principal *auth.Principal,
	req CompleteRequest) (TerminalResult, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return TerminalResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return TerminalResult{}, fmt.Errorf("runs: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskComplete,
			"POST /v1/runs/{id}/complete",
			domain.FingerprintTarget{RunID: req.RunID}, req)
		if err != nil {
			return TerminalResult{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskComplete, req.RequestKey, fingerprint,
			domain.FingerprintTarget{RunID: req.RunID})
		if err != nil {
			return TerminalResult{}, err
		}
		if record != nil {
			if !record.Completed {
				return TerminalResult{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed TerminalResult
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return TerminalResult{}, fmt.Errorf("runs: decode replayed completion: %w", err)
			}
			return replayed, nil
		}
	}

	ownership, err := s.lockOwned(ctx, tx, principal, req.RunID, req.FencingToken)
	if err != nil {
		// A repeated completion returns the stored result: the answer of
		// the first one may have been lost on the way (SPEC IDEM-004).
		replayed, replayErr := s.replayedCompletion(ctx, tx, principal, req, err)
		if replayErr == nil {
			return replayed, nil
		}
		return TerminalResult{}, err
	}

	result := req.Result
	if result.Outcome == "" {
		result.Outcome = "success"
	}

	// The artifacts of the result must belong to this run and be finalized.
	if err := s.artifacts.Validate(ctx, tx, ownership.Run.ID, result.Artifacts); err != nil {
		return TerminalResult{}, err
	}

	// A task with a Git profile must report a Git result.
	if ownership.Task.GitProfileID != nil {
		if result.Git == nil {
			return TerminalResult{}, domain.NewError(domain.CodeGitResultRequired,
				"the task requires a Git result")
		}
		if err := s.git.ValidateGitResult(ctx, tx, ownership.Run, result.Git); err != nil {
			return TerminalResult{}, err
		}
		if err := s.git.SaveResult(ctx, tx, ownership.Run, result.Git); err != nil {
			return TerminalResult{}, err
		}
	}

	run, err := s.runs.SetResult(ctx, tx, ownership.Run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusSucceeded, &result, nil, nil)
	if err != nil {
		return TerminalResult{}, err
	}
	if err := s.locks.ReleaseRun(ctx, tx, run.ID); err != nil {
		return TerminalResult{}, err
	}

	status := domain.TaskStatusDone
	eventType := eventstore.TypeTaskCompleted
	if ownership.Task.ReviewPolicy == domain.ReviewPolicyRequired {
		status = domain.TaskStatusReview
		eventType = eventstore.TypeTaskReviewed
	}

	updated := ownership.Task
	updated.Status = status
	updated.CurrentRunID = nil
	updated, err = s.tasks.Update(ctx, tx, updated.ID, ownership.Task.Revision, updated, taskstore.LifecycleOnly)
	if err != nil {
		return TerminalResult{}, err
	}

	data := map[string]any{
		"outcome":          result.Outcome,
		"summary":          result.Summary,
		"revision":         updated.Revision,
		"content_revision": updated.ContentRevision,
		"status":           string(updated.Status),
	}
	if eventType == eventstore.TypeTaskReviewed {
		// The result is only handed over for review: there is no review
		// decision yet (SPEC FIND-005).
		data["phase"] = "submitted"
		data["task_id"] = string(updated.ID)
		data["task_revision"] = nil
		data["head_commit"] = nil
		data["review_id"] = nil
		data["decision"] = nil
		data["findings"] = []domain.ReviewFinding{}
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    eventType,
		Data:    data,
	}); err != nil {
		return TerminalResult{}, err
	}

	// A completed task unblocks its dependents.
	if status == domain.TaskStatusDone {
		if err := s.propagator.Propagate(ctx, tx, updated.ID, domain.TaskStatusDone); err != nil {
			return TerminalResult{}, err
		}
	}

	outcome := TerminalResult{Run: run, Task: updated, Status: updated.Status}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskComplete,
			req.RequestKey, 200, outcome); err != nil {
			return TerminalResult{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return TerminalResult{}, fmt.Errorf("runs: commit: %w", err)
	}
	return outcome, nil
}

// replayedCompletion returns the stored result of a run that is already
// finished. The repeated request has to describe the same result: a request
// with another result is a conflict and not a replay.
func (s *Service) replayedCompletion(ctx context.Context, tx pgx.Tx,
	principal *auth.Principal, req CompleteRequest, cause error) (TerminalResult, error) {

	if domain.CodeOf(cause) != domain.CodeLeaseLost {
		return TerminalResult{}, cause
	}
	run, err := s.runs.GetTx(ctx, tx, req.RunID)
	if err != nil {
		return TerminalResult{}, cause
	}
	if run.Result == nil {
		return TerminalResult{}, cause
	}
	switch run.Status {
	case domain.RunStatusSucceeded, domain.RunStatusFailed, domain.RunStatusBlocked:
	default:
		return TerminalResult{}, cause
	}
	if req.Result.Outcome != "" && run.Result.Outcome != req.Result.Outcome {
		return TerminalResult{}, cause
	}
	if run.Result.Summary != req.Result.Summary {
		return TerminalResult{}, cause
	}
	task, err := s.tasks.GetTx(ctx, tx, run.TaskID)
	if err != nil {
		return TerminalResult{}, cause
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return TerminalResult{}, cause
	}
	return TerminalResult{Run: run, Task: task, Status: task.Status}, nil
}

// FailRequest describes the failure of a run.
type FailRequest struct {
	// RunID is the failed run.
	RunID domain.RunID
	// FencingToken is the token of the run.
	FencingToken domain.FencingToken
	// Error classifies the failure.
	Error domain.RunError
	// Salvaged is the Git work of the failed attempt that the runner
	// published anyway. It is not an accepted result: the run stays failed
	// and the task transition, the review and the failure budget do not
	// change (SPEC §9.3, §26 GIT-011).
	Salvaged *domain.RunSalvaged
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Fail terminates a run with an error.
//
// A retryable failure increases the failure budget and makes the task
// available again with a backoff. A permanent failure or an exhausted
// budget fails the task and blocks its dependents (SPEC §9.3).
func (s *Service) Fail(ctx context.Context, principal *auth.Principal,
	req FailRequest) (TerminalResult, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return TerminalResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return TerminalResult{}, fmt.Errorf("runs: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskFail,
			"POST /v1/runs/{id}/fail",
			domain.FingerprintTarget{RunID: req.RunID}, req)
		if err != nil {
			return TerminalResult{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskFail, req.RequestKey, fingerprint,
			domain.FingerprintTarget{RunID: req.RunID})
		if err != nil {
			return TerminalResult{}, err
		}
		if record != nil {
			if !record.Completed {
				return TerminalResult{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed TerminalResult
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return TerminalResult{}, fmt.Errorf("runs: decode replayed failure: %w", err)
			}
			return replayed, nil
		}
	}

	ownership, err := s.lockOwned(ctx, tx, principal, req.RunID, req.FencingToken)
	if err != nil {
		return TerminalResult{}, err
	}

	runError := req.Error
	run, err := s.runs.SetResult(ctx, tx, ownership.Run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusFailed, nil, &runError,
		salvageOfRun(ownership.Run, req.Salvaged))
	if err != nil {
		return TerminalResult{}, err
	}
	if err := s.locks.ReleaseRun(ctx, tx, run.ID); err != nil {
		return TerminalResult{}, err
	}

	updated := ownership.Task
	updated.FailedAttempts = ownership.Task.FailedAttempts + 1

	status := domain.TaskStatusReady
	eventType := eventstore.TypeTaskFailed
	reason := "retryable_failure"

	if !runError.Retryable {
		status = domain.TaskStatusFailed
		reason = "permanent_failure"
	} else if updated.FailedAttempts >= updated.MaxAttempts {
		status = domain.TaskStatusFailed
		reason = "attempts_exhausted"
	}

	updated.Status = status
	updated.CurrentRunID = nil
	updated, err = s.tasks.Update(ctx, tx, updated.ID, ownership.Task.Revision, updated, taskstore.LifecycleOnly)
	if err != nil {
		return TerminalResult{}, err
	}

	// A retryable failure delays the next attempt with an exponential
	// backoff.
	if status == domain.TaskStatusReady {
		delay := backoff(updated.FailedAttempts, run.ID)
		if err := s.setAvailableAt(ctx, tx, updated.ID, delay); err != nil {
			return TerminalResult{}, err
		}
	}

	data := map[string]any{
		"reason":           reason,
		"error":            runError.Code,
		"retryable":        runError.Retryable,
		"failed_attempts":  updated.FailedAttempts,
		"max_attempts":     updated.MaxAttempts,
		"revision":         updated.Revision,
		"content_revision": updated.ContentRevision,
		"status":           string(updated.Status),
	}
	if run.Salvaged != nil {
		// The failure also carries the work of the attempt. The flag is
		// additive: the fields of a failure stay the same.
		data["salvaged"] = true
	}
	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    eventType,
		Data:    data,
	}); err != nil {
		return TerminalResult{}, err
	}

	if status == domain.TaskStatusFailed {
		if err := s.propagator.Propagate(ctx, tx, updated.ID, domain.TaskStatusFailed); err != nil {
			return TerminalResult{}, err
		}
	}

	outcome := TerminalResult{Run: run, Task: updated, Status: updated.Status}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskFail,
			req.RequestKey, 200, outcome); err != nil {
			return TerminalResult{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return TerminalResult{}, fmt.Errorf("runs: commit: %w", err)
	}
	return outcome, nil
}

// salvageOfRun returns the salvaged block that belongs to the run.
//
// The block is self reported: the server cannot fetch the commit, but it
// checks that the block describes this very run. A block that does not match
// the handoff of the run is dropped, so a failure never stores a salvage that
// points elsewhere (SPEC §26 GIT-011).
func salvageOfRun(run domain.Run, salvaged *domain.RunSalvaged) *domain.RunSalvaged {
	if salvaged == nil || salvaged.Empty() {
		return nil
	}
	// Only a Git run has a result ref that the work of the attempt can be
	// published under.
	handoff := run.GitHandoff
	if handoff == nil || handoff.ResultRef == "" {
		return nil
	}
	if salvaged.ResultRef != handoff.ResultRef {
		return nil
	}
	if salvaged.BaseCommit != handoff.BaseCommit {
		return nil
	}
	if !githandoff.IsFullSHA(salvaged.BaseCommit) ||
		!githandoff.IsFullSHA(salvaged.HeadCommit) {
		return nil
	}
	// A salvage that does not move from the base commit is not a result.
	if salvaged.HeadCommit == salvaged.BaseCommit {
		return nil
	}
	switch salvaged.Delivery {
	case domain.GitDeliveryRemote:
		if salvaged.BundleArtifactID != nil {
			return nil
		}
	case domain.GitDeliveryBundle:
		if salvaged.BundleArtifactID == nil {
			return nil
		}
		if _, err := uuid.Parse(string(*salvaged.BundleArtifactID)); err != nil {
			return nil
		}
	default:
		return nil
	}
	return salvaged
}

// BlockRequest describes the blocking of a run.
type BlockRequest struct {
	// RunID is the blocked run.
	RunID domain.RunID
	// FencingToken is the token of the run.
	FencingToken domain.FencingToken
	// Reason explains the block.
	Reason string
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Block stops a run and blocks the task.
//
// A blocked task waits for an explicit operator decision. The block does not
// consume the failure budget (SPEC §9.3).
func (s *Service) Block(ctx context.Context, principal *auth.Principal,
	req BlockRequest) (TerminalResult, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return TerminalResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return TerminalResult{}, fmt.Errorf("runs: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskBlock,
			"POST /v1/runs/{id}/block",
			domain.FingerprintTarget{RunID: req.RunID}, req)
		if err != nil {
			return TerminalResult{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskBlock, req.RequestKey, fingerprint,
			domain.FingerprintTarget{RunID: req.RunID})
		if err != nil {
			return TerminalResult{}, err
		}
		if record != nil {
			if !record.Completed {
				return TerminalResult{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed TerminalResult
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return TerminalResult{}, fmt.Errorf("runs: decode replayed block: %w", err)
			}
			return replayed, nil
		}
	}

	ownership, err := s.lockOwned(ctx, tx, principal, req.RunID, req.FencingToken)
	if err != nil {
		return TerminalResult{}, err
	}

	run, err := s.runs.SetStatus(ctx, tx, ownership.Run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusBlocked, true)
	if err != nil {
		return TerminalResult{}, err
	}
	if err := s.locks.ReleaseRun(ctx, tx, run.ID); err != nil {
		return TerminalResult{}, err
	}

	updated := ownership.Task
	updated.Status = domain.TaskStatusBlocked
	updated.CurrentRunID = nil
	updated, err = s.tasks.Update(ctx, tx, updated.ID, ownership.Task.Revision, updated, taskstore.LifecycleOnly)
	if err != nil {
		return TerminalResult{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskBlocked,
		Data: map[string]any{
			"reason":           req.Reason,
			"revision":         updated.Revision,
			"content_revision": updated.ContentRevision,
			"status":           string(updated.Status),
		},
	}); err != nil {
		return TerminalResult{}, err
	}

	outcome := TerminalResult{Run: run, Task: updated, Status: updated.Status}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskBlock,
			req.RequestKey, 200, outcome); err != nil {
			return TerminalResult{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return TerminalResult{}, fmt.Errorf("runs: commit: %w", err)
	}
	return outcome, nil
}

// ReleaseRequest describes the release of a run.
type ReleaseRequest struct {
	// RunID is the released run.
	RunID domain.RunID
	// FencingToken is the token of the run.
	FencingToken domain.FencingToken
	// Reason explains the release.
	Reason string
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Release gives a task back to the queue.
//
// The release does not consume the failure budget: the attempt is not a
// failure (SPEC §9.3).
func (s *Service) Release(ctx context.Context, principal *auth.Principal,
	req ReleaseRequest) (TerminalResult, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return TerminalResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return TerminalResult{}, fmt.Errorf("runs: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskRelease,
			"POST /v1/runs/{id}/release",
			domain.FingerprintTarget{RunID: req.RunID}, req)
		if err != nil {
			return TerminalResult{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskRelease, req.RequestKey, fingerprint,
			domain.FingerprintTarget{RunID: req.RunID})
		if err != nil {
			return TerminalResult{}, err
		}
		if record != nil {
			if !record.Completed {
				return TerminalResult{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed TerminalResult
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return TerminalResult{}, fmt.Errorf("runs: decode replayed release: %w", err)
			}
			return replayed, nil
		}
	}

	ownership, err := s.lockOwned(ctx, tx, principal, req.RunID, req.FencingToken)
	if err != nil {
		return TerminalResult{}, err
	}

	run, err := s.runs.SetStatus(ctx, tx, ownership.Run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusReleased, true)
	if err != nil {
		return TerminalResult{}, err
	}
	if err := s.locks.ReleaseRun(ctx, tx, run.ID); err != nil {
		return TerminalResult{}, err
	}

	// The task returns to the queue, or waits for its dependencies.
	status := domain.TaskStatusReady
	satisfied, err := s.dependenciesSatisfied(ctx, tx, ownership.Task.ID)
	if err != nil {
		return TerminalResult{}, err
	}
	if !satisfied {
		status = domain.TaskStatusPending
	}

	updated := ownership.Task
	updated.Status = status
	updated.CurrentRunID = nil
	updated, err = s.tasks.Update(ctx, tx, updated.ID, ownership.Task.Revision, updated, taskstore.LifecycleOnly)
	if err != nil {
		return TerminalResult{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskReleased,
		Data: map[string]any{
			"reason":           req.Reason,
			"revision":         updated.Revision,
			"content_revision": updated.ContentRevision,
			"status":           string(updated.Status),
		},
	}); err != nil {
		return TerminalResult{}, err
	}

	outcome := TerminalResult{Run: run, Task: updated, Status: updated.Status}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskRelease,
			req.RequestKey, 200, outcome); err != nil {
			return TerminalResult{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return TerminalResult{}, fmt.Errorf("runs: commit: %w", err)
	}
	return outcome, nil
}

// setAvailableAt delays the next claim of a task.
func (s *Service) setAvailableAt(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID, delay time.Duration) error {

	if _, err := tx.Exec(ctx,
		`UPDATE tasks SET available_at = now() + make_interval(secs => $2)
		 WHERE id = $1`, taskID, delay.Seconds()); err != nil {
		return fmt.Errorf("runs: set availability: %w", err)
	}
	return nil
}

// dependenciesSatisfied reports whether every dependency of the task is done.
func (s *Service) dependenciesSatisfied(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID) (bool, error) {

	rows, err := tx.Query(ctx,
		`SELECT t.status FROM task_dependencies d
		 JOIN tasks t ON t.id = d.depends_on_id
		 WHERE d.task_id = $1`, taskID)
	if err != nil {
		return false, fmt.Errorf("runs: read dependencies: %w", err)
	}
	defer rows.Close()

	satisfied := true
	for rows.Next() {
		var status domain.TaskStatus
		if err := rows.Scan(&status); err != nil {
			return false, fmt.Errorf("runs: scan dependency status: %w", err)
		}
		if status != domain.TaskStatusDone {
			satisfied = false
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("runs: iterate dependencies: %w", err)
	}
	return satisfied, nil
}

// backoff computes the delay before the next attempt of a task.
//
// The delay grows exponentially and receives a deterministic jitter, so the
// retries of different runs do not collide.
func backoff(attempts int, runID domain.RunID) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	delay := BaseBackoff
	for i := 1; i < attempts; i++ {
		delay *= 2
		if delay >= MaxBackoff {
			delay = MaxBackoff
			break
		}
	}

	sum := sha256.Sum256([]byte(runID))
	value := binary.BigEndian.Uint32(sum[:4])
	jitter := time.Duration(float64(delay) * BackoffJitter * float64(value) / float64(^uint32(0)))
	return delay + jitter
}
