// Package runs implements the shared run ownership protocol.
//
// Every mutation of an existing run goes through this package. The protocol
// locks the task row, verifies the ownership of the run and writes the
// mutation, the audit event and the idempotency record in one transaction
// (SPEC §14 LEASE-005).
//
// The checks are:
//
//   - the authenticated agent owns the run;
//   - the run is the current active run of the task;
//   - the fencing token matches;
//   - the task is not in a forbidden terminal state.
package runs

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
	"github.com/taskmesh/taskmesh/internal/store/postgres/artifactstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/runstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
)

// Limits are the limits of the run activity.
//
// The values come from the configuration of the deployment: the correctness
// of the protocol never depends on their concrete value.
type Limits struct {
	// MaxEventBytes is the largest payload of a progress event.
	MaxEventBytes int64
	// MaxEventsPerRun is the total number of events of a run.
	MaxEventsPerRun int
	// MaxEventsPerMinute is the number of events of a run in one minute.
	MaxEventsPerMinute int
}

// DefaultLimits returns the limits used when the configuration does not
// override them.
func DefaultLimits() Limits {
	return Limits{
		MaxEventBytes:      MaxEventBytes,
		MaxEventsPerRun:    MaxEventsPerRun,
		MaxEventsPerMinute: MaxEventsPerMinute,
	}
}

// Service is the run service.
type Service struct {
	pool       *pgxpool.Pool
	tasks      *taskstore.Repository
	runs       *runstore.Repository
	events     *eventstore.Repository
	artifacts  *artifactstore.Repository
	idem       *postgres.Store
	locks      *locks.Manager
	git        *githandoff.Service
	propagator *tasks.Propagator
	limits     Limits
}

// NewService creates a run service.
//
// The limits of the run activity come from the configuration of the
// deployment.
func NewService(pool *pgxpool.Pool, limits Limits) *Service {
	if limits.MaxEventBytes <= 0 {
		limits.MaxEventBytes = MaxEventBytes
	}
	if limits.MaxEventsPerRun <= 0 {
		limits.MaxEventsPerRun = MaxEventsPerRun
	}
	if limits.MaxEventsPerMinute <= 0 {
		limits.MaxEventsPerMinute = MaxEventsPerMinute
	}
	return &Service{
		pool:       pool,
		tasks:      taskstore.NewRepository(pool),
		runs:       runstore.NewRepository(pool),
		events:     eventstore.NewRepository(pool),
		artifacts:  artifactstore.NewRepository(pool),
		idem:       postgres.NewStore(pool),
		locks:      locks.NewManager(pool),
		git:        githandoff.NewService(pool),
		propagator: tasks.NewPropagator(pool),
		limits:     limits,
	}
}

// Ownership is the verified owner of a run.
type Ownership struct {
	// Task is the locked task of the run.
	Task domain.Task
	// Run is the owned run.
	Run domain.Run
}

// lockOwned locks the task of a run and verifies the ownership.
//
// The verification never uses the pool: everything happens inside the
// transaction of the caller, so a waiting transaction cannot deadlock with
// the read.
func (s *Service) lockOwned(ctx context.Context, tx pgx.Tx,
	principal *auth.Principal, runID domain.RunID,
	fencingToken domain.FencingToken) (Ownership, error) {

	run, err := s.runs.GetTx(ctx, tx, runID)
	if errors.Is(err, domain.ErrNotFound) {
		return Ownership{}, domain.NewError(domain.CodeNoActiveRun,
			"run %s does not exist", runID)
	}
	if err != nil {
		return Ownership{}, err
	}

	task, err := s.tasks.Lock(ctx, tx, run.TaskID)
	if err != nil {
		return Ownership{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return Ownership{}, err
	}

	if run.Status != domain.RunStatusActive {
		return Ownership{}, domain.NewError(domain.CodeLeaseLost,
			"run %s is no longer active", runID).
			WithDetail("run_id", string(runID)).
			WithDetail("run_status", string(run.Status))
	}
	if task.CurrentRunID == nil || *task.CurrentRunID != run.ID {
		// The task was taken over: the run lost the ownership.
		return Ownership{}, domain.NewError(domain.CodeLeaseLost,
			"run %s is not the current run of the task", runID).
			WithDetail("run_id", string(runID))
	}
	if run.AgentID != principal.AgentID {
		return Ownership{}, domain.NewError(domain.CodeForbidden,
			"the run belongs to another agent").
			WithDetail("run_id", string(runID))
	}
	if fencingToken != 0 && run.FencingToken != fencingToken {
		return Ownership{}, domain.NewError(domain.CodeStaleFencingToken,
			"the fencing token does not match").
			WithDetail("run_id", string(runID)).
			WithDetail("expected_fencing_token", int64(run.FencingToken)).
			WithDetail("reported_fencing_token", int64(fencingToken))
	}

	return Ownership{Task: task, Run: run}, nil
}

// HeartbeatRequest describes a heartbeat.
type HeartbeatRequest struct {
	// RunID is the run of the heartbeat.
	RunID domain.RunID
	// FencingToken is the token of the run.
	FencingToken domain.FencingToken
	// LeaseSeconds overrides the lease duration of the task.
	LeaseSeconds int
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// HeartbeatResult is the outcome of a heartbeat.
type HeartbeatResult struct {
	// Run is the run of the heartbeat.
	Run domain.Run `json:"run"`
	// LeaseExpiresAt is the new deadline of the lease.
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
}

// Heartbeat extends the lease of the current run.
//
// The heartbeat of an expired run restores the lease as long as no takeover
// happened: the operation serializes with the claim on the task row
// (SPEC §14 LEASE-004).
func (s *Service) Heartbeat(ctx context.Context, principal *auth.Principal,
	req HeartbeatRequest) (HeartbeatResult, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return HeartbeatResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return HeartbeatResult{}, fmt.Errorf("runs: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskComplete,
			"POST /v1/runs/{id}/heartbeat",
			domain.FingerprintTarget{RunID: req.RunID}, req)
		if err != nil {
			return HeartbeatResult{}, err
		}
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskComplete, req.RequestKey, fingerprint,
			domain.FingerprintTarget{RunID: req.RunID})
		if err != nil {
			return HeartbeatResult{}, err
		}
		if record != nil {
			if !record.Completed {
				return HeartbeatResult{}, domain.NewError(domain.CodeIdempotencyConflict,
					"request key %q is already in progress", req.RequestKey)
			}
			var replayed HeartbeatResult
			if err := json.Unmarshal(record.Response, &replayed); err != nil {
				return HeartbeatResult{}, fmt.Errorf("runs: decode replayed heartbeat: %w", err)
			}
			return replayed, nil
		}
	}

	ownership, err := s.lockOwned(ctx, tx, principal, req.RunID, req.FencingToken)
	if err != nil {
		return HeartbeatResult{}, err
	}

	seconds := req.LeaseSeconds
	if seconds <= 0 {
		seconds = ownership.Task.LeaseSeconds
	}
	deadline, err := s.leaseDeadline(ctx, tx, seconds)
	if err != nil {
		return HeartbeatResult{}, err
	}

	updated, err := s.runs.SetLease(ctx, tx, ownership.Run.ID, deadline)
	if err != nil {
		return HeartbeatResult{}, err
	}

	result := HeartbeatResult{Run: updated, LeaseExpiresAt: deadline}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskComplete,
			req.RequestKey, 200, result); err != nil {
			return HeartbeatResult{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return HeartbeatResult{}, fmt.Errorf("runs: commit: %w", err)
	}
	return result, nil
}

// ProgressRequest describes a progress event.
type ProgressRequest struct {
	// RunID is the run of the progress event.
	RunID domain.RunID
	// FencingToken is the token of the run.
	FencingToken domain.FencingToken
	// ClientEventID makes the event idempotent.
	ClientEventID string
	// Message is the progress message.
	Message string
	// Data carries structured progress information.
	Data map[string]any
	// RenewLease extends the lease of the run.
	RenewLease bool
	// LeaseSeconds overrides the lease duration.
	LeaseSeconds int
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// ProgressResult is the outcome of a progress event.
type ProgressResult struct {
	// Event is the stored event.
	Event eventstore.Event `json:"event"`
	// Duplicate reports that the event was already stored.
	Duplicate bool `json:"duplicate"`
	// LeaseExpiresAt is the new deadline of the lease, if it was renewed.
	LeaseExpiresAt *time.Time `json:"lease_expires_at,omitempty"`
}

// Progress stores a progress event of a run.
//
// A repeated client event id does not create a second event and does not
// consume the quota of the run twice (SPEC §14 LEASE-003, IDEM-005).
func (s *Service) Progress(ctx context.Context, principal *auth.Principal,
	req ProgressRequest) (ProgressResult, error) {

	if err := principal.RequireScope(domain.ScopeTasksExecute); err != nil {
		return ProgressResult{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return ProgressResult{}, fmt.Errorf("runs: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	ownership, err := s.lockOwned(ctx, tx, principal, req.RunID, req.FencingToken)
	if err != nil {
		return ProgressResult{}, err
	}

	payload := map[string]any{}
	for key, value := range req.Data {
		payload[key] = value
	}
	if req.Message != "" {
		payload["message"] = req.Message
	}

	size, err := eventSize(payload)
	if err != nil {
		return ProgressResult{}, err
	}
	if int64(size) > s.limits.MaxEventBytes {
		return ProgressResult{}, domain.NewError(domain.CodePayloadTooLarge,
			"the progress event exceeds the size limit of %d bytes", s.limits.MaxEventBytes).
			WithDetail("size", size).
			WithDetail("limit", s.limits.MaxEventBytes)
	}

	// The quota is checked before the event is written. A duplicate event
	// does not consume the quota twice.
	duplicate, err := s.isDuplicate(ctx, tx, ownership.Run.ID, req.ClientEventID)
	if err != nil {
		return ProgressResult{}, err
	}
	if !duplicate {
		if err := s.checkQuota(ctx, tx, ownership.Run); err != nil {
			return ProgressResult{}, err
		}
	}

	event := eventstore.Event{
		TaskID:        &ownership.Task.ID,
		RunID:         &ownership.Run.ID,
		AgentID:       &principal.AgentID,
		Type:          eventstore.TypeRunProgress,
		Data:          payload,
		ClientEventID: optional(req.ClientEventID),
	}

	stored, err := s.events.Append(ctx, tx, event)
	if errors.Is(err, eventstore.ErrDuplicateClientEvent) {
		existing, err := s.eventByClientID(ctx, tx, ownership.Run.ID, req.ClientEventID)
		if err != nil {
			return ProgressResult{}, err
		}
		stored = existing
		duplicate = true
	} else if err != nil {
		return ProgressResult{}, err
	}

	var deadline *time.Time
	if req.RenewLease {
		seconds := req.LeaseSeconds
		if seconds <= 0 {
			seconds = ownership.Task.LeaseSeconds
		}
		value, err := s.leaseDeadline(ctx, tx, seconds)
		if err != nil {
			return ProgressResult{}, err
		}
		if _, err := s.runs.SetLease(ctx, tx, ownership.Run.ID, value); err != nil {
			return ProgressResult{}, err
		}
		deadline = &value
	}

	result := ProgressResult{Event: stored, Duplicate: duplicate, LeaseExpiresAt: deadline}

	if err := tx.Commit(ctx); err != nil {
		return ProgressResult{}, fmt.Errorf("runs: commit: %w", err)
	}
	return result, nil
}

// Events returns the events of a task or a run.
//
// The list is cursor compatible: a client that follows the stream never
// sees an event twice and never skips one (SPEC §25).
func (s *Service) Events(ctx context.Context, principal *auth.Principal,
	filter eventstore.Filter) ([]eventstore.Event, error) {

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return nil, err
	}
	if filter.TaskID != nil {
		task, err := s.tasks.Get(ctx, *filter.TaskID)
		if err != nil {
			return nil, err
		}
		if err := principal.RequireProject(task.ProjectID); err != nil {
			return nil, err
		}
	}
	if filter.RunID != nil {
		run, err := s.runs.Get(ctx, *filter.RunID)
		if err != nil {
			return nil, err
		}
		task, err := s.tasks.Get(ctx, run.TaskID)
		if err != nil {
			return nil, err
		}
		if err := principal.RequireProject(task.ProjectID); err != nil {
			return nil, err
		}
	}
	// Project isolation is unconditional: even an unfiltered list returns
	// only events of the principal's project. The TaskID/RunID checks above
	// stay in place so a foreign task or run still fails explicitly.
	filter.ProjectID = &principal.ProjectID
	return s.events.List(ctx, filter)
}

// Limits of the run activity.
const (
	// MaxEventBytes is the largest payload of a progress event.
	MaxEventBytes = 64 * 1024
	// MaxEventsPerMinute is the number of progress events of a run in one
	// minute.
	MaxEventsPerMinute = 60
	// MaxEventsPerRun is the total number of progress events of a run.
	MaxEventsPerRun = 1000
)

// checkQuota verifies the rate and the total quota of a run.
func (s *Service) checkQuota(ctx context.Context, tx pgx.Tx, run domain.Run) error {
	var total int
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM task_events WHERE run_id = $1`, run.ID).Scan(&total); err != nil {
		return fmt.Errorf("runs: count events: %w", err)
	}
	if total >= s.limits.MaxEventsPerRun {
		return domain.NewError(domain.CodeRateLimited,
			"the run reached the limit of %d events", s.limits.MaxEventsPerRun).
			WithDetail("limit", s.limits.MaxEventsPerRun)
	}

	var recent int
	if err := tx.QueryRow(ctx,
		`SELECT count(*) FROM task_events
		 WHERE run_id = $1 AND created_at > now() - interval '1 minute'`, run.ID).Scan(&recent); err != nil {
		return fmt.Errorf("runs: count recent events: %w", err)
	}
	if recent >= s.limits.MaxEventsPerMinute {
		return domain.NewError(domain.CodeRateLimited,
			"the run reached the limit of %d events per minute", s.limits.MaxEventsPerMinute).
			WithDetail("limit", s.limits.MaxEventsPerMinute)
	}
	return nil
}

// isDuplicate reports whether the client event id is already used by the run.
func (s *Service) isDuplicate(ctx context.Context, tx pgx.Tx, runID domain.RunID,
	clientEventID string) (bool, error) {

	if clientEventID == "" {
		return false, nil
	}
	var exists bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM task_events
		 WHERE run_id = $1 AND client_event_id = $2)`,
		runID, clientEventID).Scan(&exists); err != nil {
		return false, fmt.Errorf("runs: check duplicate event: %w", err)
	}
	return exists, nil
}

// eventByClientID returns the stored event of a client event id.
func (s *Service) eventByClientID(ctx context.Context, tx pgx.Tx, runID domain.RunID,
	clientEventID string) (eventstore.Event, error) {

	var stored eventstore.Event
	var data []byte
	err := tx.QueryRow(ctx,
		`SELECT cursor, task_id, run_id, agent_id, type, data, created_at
		 FROM task_events WHERE run_id = $1 AND client_event_id = $2`,
		runID, clientEventID).
		Scan(&stored.Cursor, &stored.TaskID, &stored.RunID, &stored.AgentID,
			&stored.Type, &data, &stored.CreatedAt)
	if err != nil {
		return eventstore.Event{}, fmt.Errorf("runs: read duplicate event: %w", err)
	}
	if err := json.Unmarshal(data, &stored.Data); err != nil {
		return eventstore.Event{}, fmt.Errorf("runs: decode duplicate event: %w", err)
	}
	return stored, nil
}

// leaseDeadline computes the lease deadline with the database clock.
func (s *Service) leaseDeadline(ctx context.Context, tx pgx.Tx,
	seconds int) (time.Time, error) {

	var deadline time.Time
	if err := tx.QueryRow(ctx,
		`SELECT now() + make_interval(secs => $1)`, seconds).Scan(&deadline); err != nil {
		return time.Time{}, fmt.Errorf("runs: compute lease deadline: %w", err)
	}
	return deadline, nil
}

// eventSize returns the encoded size of an event payload.
func eventSize(payload map[string]any) (int, error) {
	encoded, err := json.Marshal(payload)
	if err != nil {
		return 0, domain.NewError(domain.CodeInvalidRequest,
			"the progress payload cannot be encoded")
	}
	return len(encoded), nil
}

// optional returns a pointer to the value, or nil for an empty string.
func optional(value string) *string {
	if value == "" {
		return nil
	}
	return &value
}

// GitHandoff returns the public Git handoff of a run.
//
// The read model never contains credentials: the reviewer fetches the result
// with its own credentials (SPEC §26 GIT-004).
func (s *Service) GitHandoff(ctx context.Context, principal *auth.Principal,
	runID domain.RunID) (githandoff.ReviewerHandoff, error) {
	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return githandoff.ReviewerHandoff{}, err
	}
	run, err := s.runs.Get(ctx, runID)
	if err != nil {
		return githandoff.ReviewerHandoff{}, err
	}
	task, err := s.tasks.Get(ctx, run.TaskID)
	if err != nil {
		return githandoff.ReviewerHandoff{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return githandoff.ReviewerHandoff{}, err
	}
	return s.git.HandoffForRun(ctx, runID)
}

// Runs returns the attempts of a task, newest first.
//
// The read model carries the state of every attempt, including the work of a
// failed attempt that the runner salvaged under the result ref of the run
// (SPEC §26 GIT-011). A salvage is not an accepted result: the run status and
// the task state stay unchanged.
func (s *Service) Runs(ctx context.Context, principal *auth.Principal,
	taskID domain.TaskID) ([]domain.Run, error) {

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return nil, err
	}
	task, err := s.tasks.Get(ctx, taskID)
	if err != nil {
		return nil, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return nil, err
	}
	return s.runs.ByTask(ctx, taskID)
}
