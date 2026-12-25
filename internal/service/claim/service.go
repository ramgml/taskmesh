// Package claim implements the atomic claim of a task.
//
// The claim is the only place that allocates a run, a fencing token and a
// result ref. Everything happens in a single PostgreSQL transaction
// (SPEC §13 CLAIM-001):
//
//  1. the scoped request key is reserved or read;
//  2. the candidate task row is locked with FOR UPDATE SKIP LOCKED;
//  3. the status, the dependencies, the capabilities, the execution policy,
//     the assignment policy, the resources and the workspace are checked;
//  4. an expired run is closed and the attempt budget is updated;
//  5. the fencing sequence is increased and the run is created;
//  6. the locks are acquired;
//  7. the task is updated and the audit event is written;
//  8. the claim response is stored under the request key.
//
// The recovery of an expired run does not depend on a background reaper: the
// claim itself handles it (SPEC §13 CLAIM-007, CLAIM-008).
package claim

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

// Service is the claim service.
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

// NewService creates a claim service.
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

// Request describes a claim.
type Request struct {
	// TaskID claims a specific task. A nil value claims the next
	// suitable task.
	TaskID *domain.TaskID
	// Workspace is the optional workspace binding of the run.
	Workspace *domain.WorkspaceBinding
	// ClientInstanceID identifies the client of the run.
	ClientInstanceID string
	// RequiredCapabilities narrows the capabilities of the claim.
	RequiredCapabilities []domain.Capability
	// ExecutionPolicies narrows the execution policies of the claim. A
	// managed runner asks for the managed tasks only, so it never takes a
	// task of a universal client.
	ExecutionPolicies []domain.ExecutionPolicy
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Continuation is the rework block of a claim result (FIND-004).
//
// It is present only when the claim allocates a run that continues a
// run reviewed with changes requested; an ordinary claim omits it. The
// fields mirror the requesting review: TaskRevision is
// Review.TaskRevision and HeadCommit is Review.HeadCommit, or null for
// a review without a Git head commit. ContentRevision is the explicit
// alias of TaskRevision (the content token that review checked).
type Continuation struct {
	// ReviewID is the review that requested the rework.
	ReviewID domain.ReviewID `json:"review_id"`
	// ContinuationOf is the reviewed run continued by this claim.
	ContinuationOf domain.RunID `json:"continuation_of"`
	// TaskRevision is the content revision checked by the reviewer.
	TaskRevision int64 `json:"task_revision"`
	// ContentRevision is the explicit alias of TaskRevision.
	ContentRevision int64 `json:"content_revision"`
	// HeadCommit is the reviewed head commit, or null without one.
	HeadCommit *string `json:"head_commit"`
	// Summary is the summary of the requesting review.
	Summary string `json:"summary"`
	// Findings are the full findings of the requesting review. The
	// slice is never nil when the block is present.
	Findings []domain.ReviewFinding `json:"findings"`
}

// Result is the outcome of a claim.
type Result struct {
	// Claimed reports whether a run was allocated.
	Claimed bool `json:"claimed"`
	// Task is the claimed task.
	Task *domain.Task `json:"task,omitempty"`
	// Run is the allocated run.
	Run *domain.Run `json:"run,omitempty"`
	// Handoff is the Git snapshot of the run, if the task has a profile.
	Handoff *domain.GitHandoff `json:"handoff,omitempty"`
	// Continuation is the rework block of the allocated run, if the
	// claim continues a changes-requested review (FIND-004).
	Continuation *Continuation `json:"continuation,omitempty"`
	// Reason is the machine readable reason of a failed claim.
	Reason string `json:"reason,omitempty"`
}

// errorResponse is the stored response of a claim that failed.
type errorResponse struct {
	// Error is the stable error code of the failure.
	Error string `json:"error"`
	// Reason is the machine readable reason of the failure.
	Reason string `json:"reason"`
}

// decodeRecord restores the outcome of a stored claim.
//
// A stored error response is turned back into the original domain error, so
// a replay of an exhausted claim fails exactly like the original call.
func decodeRecord(record *postgres.Record) (Result, error) {
	var stored errorResponse
	if err := json.Unmarshal(record.Response, &stored); err == nil && stored.Error != "" {
		return Result{}, domain.NewError(domain.ErrorCode(stored.Error),
			"the stored claim failed with %q", stored.Error).
			WithDetail("reason", stored.Reason)
	}
	var replayed Result
	if err := json.Unmarshal(record.Response, &replayed); err != nil {
		return Result{}, fmt.Errorf("claim: decode replayed claim: %w", err)
	}
	if replayed.Continuation != nil && replayed.Continuation.Findings == nil {
		replayed.Continuation.Findings = []domain.ReviewFinding{}
	}
	return replayed, nil
}

// Reasons of a claim that did not allocate a run.
const (
	ReasonNoTaskAvailable = "no_task_available"
	ReasonNotFound        = "task_not_found"
	ReasonNotClaimable    = "task_not_claimable"
	ReasonDependencies    = "dependencies_unsatisfied"
	ReasonCapabilities    = "capability_mismatch"
	ReasonManagedOnly     = "managed_execution_required"
	ReasonAssignment      = "assignment_restricted"
	ReasonNotYetAvailable = "not_yet_available"
	ReasonAttempts        = "attempts_exhausted"
	ReasonWorkspaceBusy   = "workspace_busy"
	ReasonResourceBusy    = "resource_busy"
)

// Claim claims a specific task.
//
// The task is never substituted: when the task cannot be claimed, the
// command fails with a stable reason and no run of another task is returned
// (SPEC §13 CLAIM-005).
func (s *Service) Claim(ctx context.Context, principal *auth.Principal,
	req Request) (Result, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return Result{}, err
	}
	if req.TaskID == nil {
		return Result{}, domain.NewError(domain.CodeInvalidRequest,
			"task_id is required for an explicit claim")
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("claim: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskClaim,
			"POST /v1/tasks/{id}/claim", domain.FingerprintTarget{TaskID: *req.TaskID}, req)
		if err != nil {
			return Result{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskClaim, req.RequestKey, fingerprint,
			domain.FingerprintTarget{TaskID: *req.TaskID})
		if err != nil {
			return Result{}, err
		}
		if record != nil {
			if !record.Completed {
				return Result{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			replayed, err := decodeRecord(record)
			if err != nil {
				return Result{}, err
			}
			return replayed, nil
		}
	}

	task, err := s.lockTask(ctx, tx, *req.TaskID)
	if err != nil {
		return Result{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return Result{}, err
	}

	result, err := s.claimTask(ctx, tx, principal, task, req, true)
	if err != nil {
		if domain.CodeOf(err) == domain.CodeAttemptsExhausted {
			// The task failed because of the exhausted budget. The
			// transition is committed, so the failure is durable.
			if req.RequestKey != "" {
				if completeErr := s.idem.Complete(ctx, tx, principal.AgentID,
					postgres.OpTaskClaim, req.RequestKey, 409,
					errorResponse{Error: string(domain.CodeAttemptsExhausted),
						Reason: ReasonAttempts}); completeErr != nil {
					return Result{}, completeErr
				}
			}
			if commitErr := tx.Commit(ctx); commitErr != nil {
				return Result{}, fmt.Errorf("claim: commit: %w", commitErr)
			}
		}
		return Result{}, err
	}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskClaim,
			req.RequestKey, 200, result); err != nil {
			return Result{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("claim: commit: %w", err)
	}
	return result, nil
}

// ClaimNext claims the next suitable task of the project.
//
// A candidate that does not fit the identity never masks the rest of the
// queue: the search continues until a task is claimed or the candidates are
// exhausted (SPEC §13 CLAIM-001, CLAIM-006).
func (s *Service) ClaimNext(ctx context.Context, principal *auth.Principal,
	req Request) (Result, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return Result{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("claim: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskClaim,
			"POST /v1/tasks/claim-next", domain.FingerprintTarget{}, req)
		if err != nil {
			return Result{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskClaim, req.RequestKey, fingerprint, domain.FingerprintTarget{})
		if err != nil {
			return Result{}, err
		}
		if record != nil {
			if !record.Completed {
				return Result{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			replayed, err := decodeRecord(record)
			if err != nil {
				return Result{}, err
			}
			return replayed, nil
		}
	}

	candidates, err := s.candidates(ctx, tx, principal)
	if err != nil {
		return Result{}, err
	}

	var lastReason = ReasonNoTaskAvailable
	for _, task := range candidates {
		result, err := s.claimTask(ctx, tx, principal, task, req, false)
		if err == nil {
			if req.RequestKey != "" {
				if err := s.idem.Complete(ctx, tx, principal.AgentID,
					postgres.OpTaskClaim, req.RequestKey, 200, result); err != nil {
					return Result{}, err
				}
			}
			if err := tx.Commit(ctx); err != nil {
				return Result{}, fmt.Errorf("claim: commit: %w", err)
			}
			return result, nil
		}
		if !isSkippable(err) {
			return Result{}, err
		}
		lastReason = reasonOf(err)
	}

	result := Result{Claimed: false, Reason: lastReason}
	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskClaim,
			req.RequestKey, 200, result); err != nil {
			return Result{}, err
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("claim: commit: %w", err)
	}
	return result, nil
}

// candidates returns the tasks that may be claimed next.
//
// The selection uses the database clock and the ordering of SPEC §13
// CLAIM-004. The rows are locked with SKIP LOCKED, so a parallel claim never
// waits for the same task.
func (s *Service) candidates(ctx context.Context, tx pgx.Tx,
	principal *auth.Principal) ([]domain.Task, error) {

	rows, err := tx.Query(ctx,
		`SELECT `+taskstore.Columns+` FROM tasks
		 WHERE project_id = $1
		   AND status IN ('ready', 'running')
		   AND available_at <= now()
		 ORDER BY priority DESC, created_at ASC
		 LIMIT $2
		 FOR UPDATE SKIP LOCKED`,
		principal.ProjectID, candidateLimit)
	if err != nil {
		return nil, fmt.Errorf("claim: read candidates: %w", err)
	}
	defer rows.Close()

	candidates := make([]domain.Task, 0)
	for rows.Next() {
		task, err := taskstore.ScanTaskRow(rows)
		if err != nil {
			return nil, fmt.Errorf("claim: scan candidate: %w", err)
		}
		candidates = append(candidates, task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("claim: iterate candidates: %w", err)
	}
	return candidates, nil
}

// candidateLimit is the number of candidates a generic claim inspects.
const candidateLimit = 50

// lockTask locks a task row for the claim.
func (s *Service) lockTask(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID) (domain.Task, error) {

	task, err := s.tasks.Lock(ctx, tx, taskID)
	if errors.Is(err, domain.ErrNotFound) {
		return domain.Task{}, domain.NewError(domain.CodeTaskNotClaimable,
			"task %s does not exist", taskID).WithDetail("reason", ReasonNotFound)
	}
	return task, err
}

// claimTask allocates a run for a locked task.
//
// The explicit variant returns the reason as an error, the generic variant
// returns it as a skippable error so that the search continues.
func (s *Service) claimTask(ctx context.Context, tx pgx.Tx, principal *auth.Principal,
	task domain.Task, req Request, explicit bool) (Result, error) {

	if err := s.checkStatus(task); err != nil {
		return Result{}, err
	}
	if err := s.checkAvailability(ctx, tx, task); err != nil {
		return Result{}, err
	}
	if err := s.checkDependencies(ctx, tx, task); err != nil {
		return Result{}, err
	}
	// The execution policy is checked before the capabilities: a managed
	// task reports managed_execution_required and not the missing
	// capability of the same task (SPEC §13 CLAIM-010).
	if err := s.checkExecutionPolicyFilter(task, req.ExecutionPolicies); err != nil {
		return Result{}, err
	}
	if err := s.checkExecutionPolicy(principal, task); err != nil {
		return Result{}, err
	}
	if err := s.checkCapabilities(principal, task, req); err != nil {
		return Result{}, err
	}
	if err := s.checkAssignment(ctx, tx, principal, task); err != nil {
		return Result{}, err
	}
	if err := s.checkWorkspace(task, req); err != nil {
		return Result{}, err
	}

	// An expired run of the task is taken over by this claim.
	expired, err := s.expireRun(ctx, tx, task)
	if err != nil {
		return Result{}, err
	}
	if expired != nil {
		task = *expired
	} else if task.Status == domain.TaskStatusRunning {
		// The task is occupied by a run with a valid lease.
		return Result{}, domain.NewError(domain.CodeTaskNotClaimable,
			"the task is already running").
			WithDetail("reason", ReasonNotClaimable)
	}

	if err := s.checkBudget(ctx, tx, &task); err != nil {
		return Result{}, err
	}

	run, handoff, block, err := s.allocate(ctx, tx, principal, task, req)
	if err != nil {
		return Result{}, err
	}

	if err := s.locks.Acquire(ctx, tx, locks.AcquireRequest{
		RunID:         run.ID,
		TaskID:        task.ID,
		HostID:        workspaceHost(req.Workspace),
		WorkspaceID:   workspaceID(req.Workspace),
		WorkspaceMode: workspaceMode(task),
		Resources:     task.ExclusiveResources,
	}); err != nil {
		return Result{}, err
	}

	updated := task
	updated.Status = domain.TaskStatusRunning
	updated.CurrentRunID = &run.ID
	updated.FencingSeq = task.FencingSeq + 1

	updated, err = s.tasks.Update(ctx, tx, task.ID, task.Revision, updated, taskstore.LifecycleOnly)
	if err != nil {
		return Result{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		RunID:   &run.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskClaimed,
		Data: map[string]any{
			"run_id":           string(run.ID),
			"fencing_seq":      int64(updated.FencingSeq),
			"attempt":          run.Attempt,
			"lease_until":      run.LeaseExpiresAt,
			"result_ref":       resultRefOf(handoff),
			"content_revision": updated.ContentRevision,
		},
	}); err != nil {
		return Result{}, err
	}

	// Reading the findings of a rework requires tasks:read (FINDINGS_DELIVERY
	// spec §2). A principal without the scope still claims the task and the
	// run still continues the reviewed run, but the continuation block with
	// the summary and findings is not disclosed. The stored idempotency
	// response is keyed by agent, so a replay returns exactly the block (or
	// its absence) the original principal received.
	continuation := block
	if principal.RequireScope(domain.ScopeTasksRead) != nil {
		continuation = nil
	}

	return Result{
		Claimed:      true,
		Task:         &updated,
		Run:          &run,
		Handoff:      handoff,
		Continuation: continuation,
	}, nil
}

// checkDependencies verifies that every dependency of the task is done.
func (s *Service) checkDependencies(ctx context.Context, tx pgx.Tx,
	task domain.Task) error {

	rows, err := tx.Query(ctx,
		`SELECT t.status FROM task_dependencies d
		 JOIN tasks t ON t.id = d.depends_on_id
		 WHERE d.task_id = $1`, task.ID)
	if err != nil {
		return fmt.Errorf("claim: read dependencies: %w", err)
	}
	defer rows.Close()

	for rows.Next() {
		var status domain.TaskStatus
		if err := rows.Scan(&status); err != nil {
			return fmt.Errorf("claim: scan dependency status: %w", err)
		}
		if status != domain.TaskStatusDone {
			return domain.NewError(domain.CodeDependenciesUnsat,
				"the task has an unfinished dependency").
				WithDetail("reason", ReasonDependencies)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("claim: iterate dependencies: %w", err)
	}
	return nil
}

// checkCapabilities verifies that the identity satisfies the requirements of
// the task.
func (s *Service) checkCapabilities(principal *auth.Principal, task domain.Task,
	req Request) error {

	for _, required := range task.RequiredCapabilities {
		if !hasCapability(principal.Capabilities, required) {
			return domain.NewError(domain.CodeCapabilityMismatch,
				"the identity lacks the capability %q", required).
				WithDetail("reason", ReasonCapabilities).
				WithDetail("capability", string(required))
		}
	}
	for _, requested := range req.RequiredCapabilities {
		if !hasCapability(principal.Capabilities, requested) {
			return domain.NewError(domain.CodeCapabilityMismatch,
				"the identity lacks the capability %q", requested).
				WithDetail("reason", ReasonCapabilities).
				WithDetail("capability", string(requested))
		}
	}
	return nil
}

// checkExecutionPolicyFilter verifies that the task belongs to the policies
// the caller asked for.
func (s *Service) checkExecutionPolicyFilter(task domain.Task,
	policies []domain.ExecutionPolicy) error {

	if len(policies) == 0 {
		return nil
	}
	for _, policy := range policies {
		if policy == task.ExecutionPolicy {
			return nil
		}
	}
	return domain.NewError(domain.CodeTaskNotClaimable,
		"the task has another execution policy").
		WithDetail("reason", "execution_policy_mismatch").
		WithDetail("execution_policy", string(task.ExecutionPolicy))
}

// checkExecutionPolicy verifies that the identity may execute the task.
//
// An explicit claim of a managed task by a universal client fails with
// managed_execution_required; a generic claim simply skips the task
// (SPEC §13 CLAIM-010).
func (s *Service) checkExecutionPolicy(principal *auth.Principal,
	task domain.Task) error {

	if task.ExecutionPolicy != domain.ExecutionPolicyManaged {
		return nil
	}
	if principal.HasCapability(domain.CapabilityManagedExecution) {
		return nil
	}
	return domain.NewError(domain.CodeManagedExecutionReq,
		"the task requires a managed runner").
		WithDetail("reason", ReasonManagedOnly)
}

// checkAssignment verifies the assignment policy of the task.
//
// The deadline of the preference is compared with the database clock
// (SPEC §13 CLAIM-011).
func (s *Service) checkAssignment(ctx context.Context, tx pgx.Tx,
	principal *auth.Principal, task domain.Task) error {

	switch task.AssignmentPolicy {
	case domain.AssignmentPolicyOriginalOnly:
		if task.PreferredAgentID != nil && *task.PreferredAgentID != principal.AgentID {
			return domain.NewError(domain.CodeAssignmentRestricted,
				"the task is restricted to another agent").
				WithDetail("reason", ReasonAssignment).
				WithDetail("preferred_agent_id", string(*task.PreferredAgentID))
		}
	case domain.AssignmentPolicyPreferOriginal:
		if task.PreferredAgentID == nil || *task.PreferredAgentID == principal.AgentID {
			return nil
		}
		if task.PreferredUntil == nil {
			return nil
		}
		var expired bool
		if err := tx.QueryRow(ctx,
			`SELECT $1::timestamptz <= now()`, *task.PreferredUntil).Scan(&expired); err != nil {
			return fmt.Errorf("claim: read preference deadline: %w", err)
		}
		if !expired {
			return domain.NewError(domain.CodeAssignmentRestricted,
				"the task prefers another agent until the deadline").
				WithDetail("reason", ReasonAssignment).
				WithDetail("preferred_agent_id", string(*task.PreferredAgentID))
		}
	}
	return nil
}

// expireRun closes an expired run of the task.
//
// The expired run becomes `expired`, the attempt counter grows and the
// locks of the run are released. The task itself stays claimable when the
// attempt budget allows another attempt.
func (s *Service) expireRun(ctx context.Context, tx pgx.Tx,
	task domain.Task) (*domain.Task, error) {

	if task.CurrentRunID == nil {
		return nil, nil
	}

	run, err := s.runs.GetTx(ctx, tx, *task.CurrentRunID)
	if errors.Is(err, domain.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if run.Status != domain.RunStatusActive {
		return nil, nil
	}

	var expired bool
	if err := tx.QueryRow(ctx,
		`SELECT lease_expires_at <= now() FROM task_runs WHERE id = $1`, run.ID).Scan(&expired); err != nil {
		return nil, fmt.Errorf("claim: read lease deadline: %w", err)
	}
	if !expired {
		return nil, nil
	}

	if _, err := s.runs.SetStatus(ctx, tx, run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusExpired, true); err != nil {
		return nil, err
	}
	if err := s.locks.ReleaseRun(ctx, tx, run.ID); err != nil {
		return nil, err
	}

	updated := task
	updated.FailedAttempts = task.FailedAttempts + 1

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID: &task.ID,
		RunID:  &run.ID,
		Type:   eventstore.TypeTaskTakeover,
		Data: map[string]any{
			"reason":          "lease_expired",
			"failed_attempts": updated.FailedAttempts,
		},
	}); err != nil {
		return nil, err
	}

	return &updated, nil
}

// checkBudget verifies the attempt budget of the task.
//
// When the budget is exhausted the task fails and its dependents are blocked
// in the same transaction (SPEC §9.3).
func (s *Service) checkBudget(ctx context.Context, tx pgx.Tx,
	task *domain.Task) error {

	if task.FailedAttempts < task.MaxAttempts {
		return nil
	}

	failed := *task
	failed.Status = domain.TaskStatusFailed
	failed.CurrentRunID = nil
	if _, err := s.tasks.Update(ctx, tx, failed.ID, failed.Revision, failed, taskstore.LifecycleOnly); err != nil {
		return err
	}
	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID: &failed.ID,
		Type:   eventstore.TypeTaskFailed,
		Data: map[string]any{
			"reason":          "attempts_exhausted",
			"failed_attempts": failed.FailedAttempts,
			"max_attempts":    failed.MaxAttempts,
		},
	}); err != nil {
		return err
	}
	if err := s.propagator.Propagate(ctx, tx, failed.ID, domain.TaskStatusFailed); err != nil {
		return err
	}
	*task = failed

	return domain.NewError(domain.CodeAttemptsExhausted,
		"the task exhausted its attempt budget").
		WithDetail("reason", ReasonAttempts).
		WithDetail("failed_attempts", task.FailedAttempts).
		WithDetail("max_attempts", task.MaxAttempts)
}

// checkStatus verifies that the task may be claimed at all.
func (s *Service) checkStatus(task domain.Task) error {
	switch task.Status {
	case domain.TaskStatusReady, domain.TaskStatusPending, domain.TaskStatusRunning:
		return nil
	default:
		return domain.NewError(domain.CodeTaskNotClaimable,
			"the task is %s and cannot be claimed", task.Status).
			WithDetail("reason", ReasonNotClaimable).
			WithDetail("status", string(task.Status))
	}
}

// checkAvailability verifies that the task may be claimed already.
//
// The comparison uses the database clock (SPEC §14 LEASE-001).
func (s *Service) checkAvailability(ctx context.Context, tx pgx.Tx,
	task domain.Task) error {

	var available bool
	if err := tx.QueryRow(ctx,
		`SELECT available_at <= now() FROM tasks WHERE id = $1`, task.ID).Scan(&available); err != nil {
		return fmt.Errorf("claim: read availability: %w", err)
	}
	if !available {
		return domain.NewError(domain.CodeTaskNotClaimable,
			"the task is not available yet").
			WithDetail("reason", ReasonNotYetAvailable)
	}
	return nil
}

// checkWorkspace verifies that a task with a workspace mode received a
// binding.
func (s *Service) checkWorkspace(task domain.Task, req Request) error {
	if !task.WorkspaceMode.RequiresWorkspace() {
		return nil
	}
	if req.Workspace == nil || req.Workspace.HostID == "" || req.Workspace.WorkspaceID == "" {
		return domain.NewError(domain.CodeWorkspaceRequired,
			"the task requires a workspace binding").
			WithDetail("reason", ReasonWorkspaceBusy)
	}
	return nil
}

// allocate creates the run of a claim.
//
// The run id, the fencing token and the result ref are allocated here and
// nowhere else (SPEC §26 GIT-002).
func (s *Service) allocate(ctx context.Context, tx pgx.Tx, principal *auth.Principal,
	task domain.Task, req Request) (domain.Run, *domain.GitHandoff, *Continuation, error) {

	runID := domain.NewRunID()
	fencing := task.FencingSeq + 1
	attempt := task.FailedAttempts + 1

	lease, err := s.leaseDeadline(ctx, tx, task.LeaseSeconds)
	if err != nil {
		return domain.Run{}, nil, nil, err
	}

	continuation, review, reviewed, err := s.continuation(ctx, tx, task)
	if err != nil {
		return domain.Run{}, nil, nil, err
	}
	block := continuationBlock(reviewed)

	run := domain.Run{
		ID:                    runID,
		TaskID:                task.ID,
		TaskRevision:          task.ContentRevision,
		TaskLifecycleRevision: &task.Revision,
		TaskSnapshot:          snapshotOf(task),
		AgentID:               principal.AgentID,
		ClientInstanceID:      req.ClientInstanceID,
		Attempt:               attempt,
		FencingToken:          domain.FencingToken(fencing),
		Status:                domain.RunStatusActive,
		LeaseExpiresAt:        lease,
		Workspace:             req.Workspace,
		ContinuationOf:        continuation,
		ReviewID:              review,
		VerificationLevel:     domain.VerificationSelfReported,
	}
	if principal.HasCapability(domain.CapabilityManagedExecution) {
		run.VerificationLevel = domain.VerificationRunnerAttested
	}

	prepared, err := s.git.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task:           task,
		RunID:          runID,
		Attempt:        attempt,
		ContinuationOf: continuation,
		ReviewID:       review,
	})
	if err != nil {
		return domain.Run{}, nil, nil, err
	}

	created, err := s.runs.Create(ctx, tx, run)
	if err != nil {
		return domain.Run{}, nil, nil, err
	}

	if prepared.Handoff != nil {
		updated, err := s.runs.SetGitHandoff(ctx, tx, created.ID, *prepared.Handoff)
		if err != nil {
			return domain.Run{}, nil, nil, err
		}
		created = updated
	}

	return created, prepared.Handoff, block, nil
}

// continuation returns the reviewed run of a rework, its review and the
// requesting review record itself.
//
// The continuation is derived from the last changes requested review of the
// task: the new run continues the reviewed one (SPEC §26 REWORK-002).
func (s *Service) continuation(ctx context.Context, tx pgx.Tx,
	task domain.Task) (*domain.RunID, *domain.ReviewID, *domain.Review, error) {

	if task.AssignmentPolicy != domain.AssignmentPolicyPreferOriginal &&
		task.AssignmentPolicy != domain.AssignmentPolicyOriginalOnly {
		return nil, nil, nil, nil
	}

	reviews, err := s.reviews.ByTaskTx(ctx, tx, task.ID)
	if err != nil {
		return nil, nil, nil, err
	}
	for i := range reviews {
		review := reviews[i]
		if review.Decision != domain.ReviewDecisionChangesRequested {
			continue
		}
		// The review's content token is historical: a content PATCH
		// between the review and this claim does not block the
		// continuation. The block reports the token the reviewer
		// checked, while the new run's snapshot carries the task's
		// current content revision (see allocate/snapshotOf).
		runID := review.RunID
		reviewID := review.ID
		return &runID, &reviewID, &review, nil
	}
	return nil, nil, nil, nil
}

// continuationBlock builds the FIND-004 block of a claim result from the
// requesting review.
//
// The review is the record already loaded inside the claim transaction,
// so the block needs no second read: unlike
// githandoff.BuildContinuation, which re-reads the findings through the
// pool, this builder never takes another pool connection while the claim
// transaction holds one. The fields are the same ones BuildContinuation
// exposes: the review summary, its task revision and its head commit
// (null when the review recorded none, e.g. a non-Git result).
func continuationBlock(review *domain.Review) *Continuation {
	if review == nil {
		return nil
	}
	findings := make([]domain.ReviewFinding, len(review.Findings))
	copy(findings, review.Findings)

	var headCommit *string
	if review.HeadCommit != "" {
		headCommit = new(string)
		*headCommit = review.HeadCommit
	}

	contentRevision := review.ContentRevision
	if contentRevision == 0 {
		contentRevision = review.TaskRevision
	}

	return &Continuation{
		ReviewID:        review.ID,
		ContinuationOf:  review.RunID,
		TaskRevision:    review.TaskRevision,
		ContentRevision: contentRevision,
		HeadCommit:      headCommit,
		Summary:         review.Summary,
		Findings:        findings,
	}
}

// leaseDeadline computes the lease deadline with the database clock.
func (s *Service) leaseDeadline(ctx context.Context, tx pgx.Tx,
	seconds int) (time.Time, error) {

	var deadline time.Time
	if err := tx.QueryRow(ctx,
		`SELECT now() + make_interval(secs => $1)`, seconds).Scan(&deadline); err != nil {
		return time.Time{}, fmt.Errorf("claim: compute lease deadline: %w", err)
	}
	return deadline, nil
}

// snapshotOf builds the immutable snapshot of a task.
func snapshotOf(task domain.Task) domain.TaskSnapshot {
	return domain.TaskSnapshot{
		Revision:             task.Revision,
		ContentRevision:      task.ContentRevision,
		Title:                task.Title,
		Instructions:         task.Instructions,
		AcceptanceCriteria:   task.AcceptanceCriteria,
		RequiredCapabilities: task.RequiredCapabilities,
		ExecutionPolicy:      task.ExecutionPolicy,
		ReviewPolicy:         task.ReviewPolicy,
		WorkspaceMode:        task.WorkspaceMode,
		ExclusiveResources:   task.ExclusiveResources,
		Context:              task.Context,
	}
}

// workspaceHost returns the host of a workspace binding.
func workspaceHost(binding *domain.WorkspaceBinding) string {
	if binding == nil {
		return ""
	}
	return binding.HostID
}

// workspaceID returns the workspace of a binding.
func workspaceID(binding *domain.WorkspaceBinding) string {
	if binding == nil {
		return ""
	}
	return binding.WorkspaceID
}

// workspaceMode returns the lock mode a task requires.
func workspaceMode(task domain.Task) domain.LockMode {
	switch task.WorkspaceMode {
	case domain.WorkspaceModeRead:
		return domain.LockModeRead
	case domain.WorkspaceModeWrite:
		return domain.LockModeWrite
	default:
		return ""
	}
}

// hasCapability reports whether the list contains the capability.
func hasCapability(have []domain.Capability, want domain.Capability) bool {
	for _, capability := range have {
		if capability == want {
			return true
		}
	}
	return false
}

// resultRefOf returns the result ref of a handoff.
func resultRefOf(handoff *domain.GitHandoff) string {
	if handoff == nil {
		return ""
	}
	return handoff.ResultRef
}

// isSkippable reports whether a candidate can be skipped by a generic
// claim.
func isSkippable(err error) bool {
	switch domain.CodeOf(err) {
	case domain.CodeDependenciesUnsat, domain.CodeCapabilityMismatch,
		domain.CodeManagedExecutionReq, domain.CodeAssignmentRestricted,
		domain.CodeTaskNotClaimable, domain.CodeAttemptsExhausted,
		domain.CodeWorkspaceBusy, domain.CodeResourceBusy,
		domain.CodeWorkspaceRequired:
		return true
	default:
		return false
	}
}

// reasonOf returns the machine readable reason of an error.
func reasonOf(err error) string {
	if detail, ok := domain.DetailOf(err, "reason"); ok {
		if reason, ok := detail.(string); ok {
			return reason
		}
	}
	return ReasonNotClaimable
}
