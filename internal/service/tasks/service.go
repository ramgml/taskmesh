// Package tasks implements the task application service.
//
// The service owns the task lifecycle commands: create, read, update, list,
// subtasks and dependencies. It enforces the rules of SPEC §9, §11 and §12 on
// top of the persistence layer:
//
//   - a task is created pending and becomes ready when every dependency is
//     done;
//   - a substantive PATCH is rejected while the task is running or in
//     review;
//   - a dependency cycle can never be stored;
//   - every state change writes an audit event in the same transaction.
package tasks

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	"github.com/taskmesh/taskmesh/internal/store/postgres/commentstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/reviewstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
)

// Service is the task application service.
type Service struct {
	pool     *pgxpool.Pool
	tasks    *taskstore.Repository
	events   *eventstore.Repository
	idem     *postgres.Store
	git      *githandoff.Service
	reviews  *reviewstore.Repository
	comments *commentstore.Repository
}

// NewService creates a task service.
func NewService(pool *pgxpool.Pool) *Service {
	return &Service{
		pool:     pool,
		tasks:    taskstore.NewRepository(pool),
		events:   eventstore.NewRepository(pool),
		idem:     postgres.NewStore(pool),
		git:      githandoff.NewService(pool),
		reviews:  reviewstore.NewRepository(pool),
		comments: commentstore.NewRepository(pool),
	}
}

// CreateRequest describes a new task.
type CreateRequest struct {
	// Title is the short name of the task.
	Title string
	// Instructions is the full brief of the task.
	Instructions string
	// AcceptanceCriteria are the verifiable conditions of the task.
	AcceptanceCriteria []string
	// ParentTaskID links the task to a parent task.
	ParentTaskID *domain.TaskID
	// DependsOn lists the tasks this task depends on.
	DependsOn []domain.TaskID
	// Priority orders the tasks in the scheduling queue.
	Priority int
	// RequiredCapabilities are the capabilities an executor must have.
	RequiredCapabilities []domain.Capability
	// ExecutionPolicy constrains the executors of the task.
	ExecutionPolicy domain.ExecutionPolicy
	// ReviewPolicy decides whether the result needs a review.
	ReviewPolicy domain.ReviewPolicy
	// WorkspaceMode declares the workspace access the task needs.
	WorkspaceMode domain.WorkspaceMode
	// ExclusiveResources are the resources the task locks exclusively.
	ExclusiveResources []string
	// MaxAttempts is the failure budget of the task.
	MaxAttempts int
	// LeaseSeconds is the duration of a run lease.
	LeaseSeconds int
	// AvailableAt delays the first claim.
	AvailableAt *time.Time
	// Context carries structured task context.
	Context map[string]any
	// GitProfileID selects the Git remote profile of the task.
	GitProfileID *domain.GitProfileID
	// BaseCommit is the base commit of the task.
	BaseCommit string
	// AssignmentPolicy restricts which agent may claim the task.
	AssignmentPolicy domain.AssignmentPolicy
	// PreferredAgentID is the preferred executor of the task.
	PreferredAgentID *domain.AgentID
	// PreferredUntil is the deadline of the assignment preference.
	PreferredUntil *time.Time
	// IntegrationManifest registers the integration commit of a task with
	// several Git dependencies (SPEC §26 GIT-008).
	IntegrationManifest *domain.IntegrationManifest
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// DefaultMaxAttempts is the failure budget of a task that does not set one.
const DefaultMaxAttempts = 3

// DefaultLeaseSeconds is the lease duration of a task that does not set one.
const DefaultLeaseSeconds = 300

// MaxLeaseSeconds is the largest lease duration a task may request.
const MaxLeaseSeconds = 86400

// Create stores a new task.
//
// The command is idempotent: a replay of the same request key returns the
// task created by the original call and does not create a second task.
func (s *Service) Create(ctx context.Context, principal *auth.Principal,
	req CreateRequest) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeTasksCreate); err != nil {
		return domain.Task{}, err
	}

	task, err := s.buildTask(principal, req)
	if err != nil {
		return domain.Task{}, err
	}

	fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskCreate,
		"POST /v1/tasks", domain.FingerprintTarget{}, req)
	if err != nil {
		return domain.Task{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Task{}, fmt.Errorf("tasks: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	status, err := s.initialStatus(ctx, tx, req.DependsOn)
	if err != nil {
		return domain.Task{}, err
	}
	task.Status = status

	if req.RequestKey != "" {
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskCreate, req.RequestKey, fingerprint, domain.FingerprintTarget{})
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
				return domain.Task{}, fmt.Errorf("tasks: decode replayed task: %w", err)
			}
			return replayed, nil
		}
	}

	created, err := s.tasks.CreateTx(ctx, tx, task)
	if err != nil {
		return domain.Task{}, err
	}

	for _, dependency := range req.DependsOn {
		if err := s.tasks.AddDependency(ctx, tx, created.ID, dependency); err != nil {
			return domain.Task{}, err
		}
	}

	// The integration manifest names the direct Git dependencies of the
	// task, so it can only be checked after the dependencies are stored.
	if created.IntegrationManifest != nil {
		if err := s.git.ValidateManifest(ctx, tx, created, created.IntegrationManifest); err != nil {
			return domain.Task{}, err
		}
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &created.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskCreated,
		Data: map[string]any{
			"revision":   created.Revision,
			"status":     string(created.Status),
			"parent_id":  parentOrEmpty(created.ParentTaskID),
			"depends_on": dependencyIDs(req.DependsOn),
		},
	}); err != nil {
		return domain.Task{}, err
	}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskCreate,
			req.RequestKey, 201, created); err != nil {
			return domain.Task{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Task{}, fmt.Errorf("tasks: commit: %w", err)
	}
	return created, nil
}

// CreateSubtask stores a new task linked to a parent task.
//
// The parent link expresses decomposition only: it does not change the
// readiness of the parent (SPEC §9.2).
func (s *Service) CreateSubtask(ctx context.Context, principal *auth.Principal,
	parentID domain.TaskID, req CreateRequest) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeTasksCreate); err != nil {
		return domain.Task{}, err
	}
	parent, err := s.tasks.Get(ctx, parentID)
	if err != nil {
		return domain.Task{}, err
	}
	if err := principal.RequireProject(parent.ProjectID); err != nil {
		return domain.Task{}, err
	}

	req.ParentTaskID = &parentID
	return s.Create(ctx, principal, req)
}

// UpdateRequest describes a substantive change of a task.
type UpdateRequest struct {
	// TaskID is the task to change.
	TaskID domain.TaskID
	// ExpectedRevision is the revision the caller has read.
	ExpectedRevision int64
	// Title is the new title.
	Title *string
	// Instructions is the new brief.
	Instructions *string
	// AcceptanceCriteria are the new acceptance criteria.
	AcceptanceCriteria []string
	// Priority is the new priority.
	Priority *int
	// RequiredCapabilities are the new required capabilities.
	RequiredCapabilities []domain.Capability
	// ExecutionPolicy is the new execution policy.
	ExecutionPolicy *domain.ExecutionPolicy
	// ReviewPolicy is the new review policy.
	ReviewPolicy *domain.ReviewPolicy
	// WorkspaceMode is the new workspace mode.
	WorkspaceMode *domain.WorkspaceMode
	// ExclusiveResources are the new exclusive resources.
	ExclusiveResources []string
	// MaxAttempts is the new failure budget.
	MaxAttempts *int
	// AvailableAt is the new claim availability.
	AvailableAt *time.Time
	// Context is the new task context.
	Context map[string]any
	// GitProfileID is the new Git remote profile.
	GitProfileID *domain.GitProfileID
	// BaseCommit is the new base commit.
	BaseCommit *string
	// AssignmentPolicy is the new assignment policy.
	AssignmentPolicy *domain.AssignmentPolicy
	// PreferredAgentID is the new preferred executor.
	PreferredAgentID *domain.AgentID
	// PreferredUntil is the new preference deadline.
	PreferredUntil *time.Time
	// IntegrationManifest registers the integration commit of a task with
	// several Git dependencies (SPEC §26 GIT-008).
	IntegrationManifest *domain.IntegrationManifest
	// RequestKey makes the command idempotent.
	RequestKey domain.RequestKey
}

// Update applies a substantive change to a task.
//
// The command never changes the status, the current run, the fencing token or
// the locks: those are owned by the specialized commands (SPEC §9.1).
func (s *Service) Update(ctx context.Context, principal *auth.Principal,
	req UpdateRequest) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeTasksCreate); err != nil {
		return domain.Task{}, err
	}
	if req.ExpectedRevision <= 0 {
		return domain.Task{}, domain.NewError(domain.CodeInvalidRequest,
			"expected_revision is required")
	}

	fingerprint, err := domain.NewRequestFingerprint(postgres.OpTaskUpdate,
		"PATCH /v1/tasks/{id}", domain.FingerprintTarget{TaskID: req.TaskID}, req)
	if err != nil {
		return domain.Task{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Task{}, fmt.Errorf("tasks: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if req.RequestKey != "" {
		record, err := s.idem.Reserve(ctx, tx, principal.AgentID,
			postgres.OpTaskUpdate, req.RequestKey, fingerprint,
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
				return domain.Task{}, fmt.Errorf("tasks: decode replayed task: %w", err)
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

	// A substantive change while a run is active or under review would let
	// the old result finish a revision the caller never saw.
	switch task.Status {
	case domain.TaskStatusRunning, domain.TaskStatusReview:
		return domain.Task{}, domain.NewError(domain.CodeInvalidState,
			"task %s is %s and cannot be patched", task.ID, task.Status).
			WithDetail("status", string(task.Status))
	}

	if task.Revision != req.ExpectedRevision {
		return domain.Task{}, domain.NewError(domain.CodeRevisionConflict,
			"task %s has revision %d, expected %d",
			task.ID, task.Revision, req.ExpectedRevision).
			WithDetail("current_revision", task.Revision).
			WithDetail("expected_revision", req.ExpectedRevision)
	}

	before := task
	applyUpdate(&task, req)

	// The content revision grows only when a content field actually
	// changes; a PATCH that repeats the current values is a lifecycle-only
	// update (both numbers are computed from the diff under the row lock,
	// never from the request).
	intent := taskstore.LifecycleOnly
	if contentChanged(before, task) {
		intent = taskstore.ContentChange
	}

	if err := validateTask(&task); err != nil {
		return domain.Task{}, err
	}

	// The integration manifest is checked against the current dependencies
	// of the task before it becomes part of the new revision.
	if req.IntegrationManifest != nil {
		if err := s.git.ValidateManifest(ctx, tx, task, req.IntegrationManifest); err != nil {
			return domain.Task{}, err
		}
	}

	updated, err := s.tasks.Update(ctx, tx, task.ID, req.ExpectedRevision, task, intent)
	if err != nil {
		return domain.Task{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskUpdated,
		Data: map[string]any{
			"revision":         updated.Revision,
			"content_revision": updated.ContentRevision,
			"status":           string(updated.Status),
		},
	}); err != nil {
		return domain.Task{}, err
	}

	if req.RequestKey != "" {
		if err := s.idem.Complete(ctx, tx, principal.AgentID, postgres.OpTaskUpdate,
			req.RequestKey, 200, updated); err != nil {
			return domain.Task{}, err
		}
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Task{}, fmt.Errorf("tasks: commit: %w", err)
	}
	return updated, nil
}

// Get returns a single task.
func (s *Service) Get(ctx context.Context, principal *auth.Principal,
	taskID domain.TaskID) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return domain.Task{}, err
	}
	task, err := s.tasks.Get(ctx, taskID)
	if err != nil {
		return domain.Task{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return domain.Task{}, err
	}
	return task, nil
}

// DefaultReviewsLimit is the number of reviews GetDetail returns when
// the caller does not set a limit (FIND-003).
const DefaultReviewsLimit = 100

// MaxReviewsLimit is the largest number of reviews GetDetail may return.
const MaxReviewsLimit = 500

// DefaultCommentsLimit is the number of comments GetDetail previews when
// the caller does not set a limit (SPEC §9.4 CMT-003).
const DefaultCommentsLimit = 50

// MaxCommentsLimit is the largest comments preview GetDetail may return.
const MaxCommentsLimit = 100

// Detail is the task read projection shared by the REST and MCP task_get
// tools (FIND-003, FIND-008): the task together with its reviews, newest
// first and bounded by the requested reviews limit.
//
// Reviews are newest-first (created_at DESC, id DESC, as ordered by the
// store); LastReview is the first element of Reviews, or nil when the task
// has never been reviewed. The findings order inside a review is the
// existing store order and is not changed here.
type Detail struct {
	// Task is the task itself.
	Task domain.Task `json:"task"`
	// Reviews holds up to the requested limit of reviews of the task,
	// newest first. It is never nil: an unreviewed task projects to an
	// empty array.
	Reviews []domain.Review `json:"reviews"`
	// LastReview is the most recent review of the task (any decision), or
	// nil when the task has never been reviewed.
	LastReview *domain.Review `json:"last_review"`
	// Comments holds the bounded newest-first preview of the task comments
	// (SPEC §9.4 CMT-003). It is never nil: a suppressed or empty preview
	// projects to an empty array. It is independent of Reviews.
	Comments []domain.TaskComment `json:"comments"`
	// CommentsNextCursor continues the comments preview, or nil when the
	// preview is suppressed or exhausted.
	CommentsNextCursor *string `json:"comments_next_cursor"`
}

// DetailOptions bounds the projections of GetDetailWithOptions.
type DetailOptions struct {
	// ReviewsLimit bounds Reviews; zero selects DefaultReviewsLimit.
	ReviewsLimit int
	// CommentsLimit bounds the comments preview: nil selects
	// DefaultCommentsLimit, 0 suppresses the preview (empty comments and a
	// null cursor), any other value must be within 1..MaxCommentsLimit.
	CommentsLimit *int
	// CommentsCursor continues a previous comments preview; empty reads
	// from the newest comment. It must not be set when the preview is
	// suppressed.
	CommentsCursor string
}

// GetDetail returns a task together with its review projection and the
// default comments preview.
//
// reviewsLimit bounds the returned reviews: zero selects
// DefaultReviewsLimit, a negative value or a value above MaxReviewsLimit
// is rejected with invalid_request. The reviews are newest first, so
// LastReview is always the most recent review in full whenever the limit
// is at least 1.
//
// The authorization is exactly that of Get (scope tasks:read plus project
// membership, FIND-009): the reviews — and with them the findings — are
// loaded only after Get has succeeded, so a refused read never exposes
// findings.
func (s *Service) GetDetail(ctx context.Context, principal *auth.Principal,
	taskID domain.TaskID, reviewsLimit int) (Detail, error) {

	return s.GetDetailWithOptions(ctx, principal, taskID, DetailOptions{
		ReviewsLimit: reviewsLimit,
	})
}

// GetDetailWithOptions returns a task together with its review projection
// and a bounded comments preview (SPEC §9.4 CMT-003).
//
// The comments limit is independent of the reviews limit: nil selects
// DefaultCommentsLimit, 0 suppresses the preview, and values outside
// 0..MaxCommentsLimit are rejected with invalid_request. Comments are
// newest first; CommentsNextCursor continues the preview.
func (s *Service) GetDetailWithOptions(ctx context.Context, principal *auth.Principal,
	taskID domain.TaskID, opts DetailOptions) (Detail, error) {

	task, err := s.Get(ctx, principal, taskID)
	if err != nil {
		return Detail{}, err
	}

	limit := opts.ReviewsLimit
	if limit == 0 {
		limit = DefaultReviewsLimit
	}
	if limit < 0 || limit > MaxReviewsLimit {
		return Detail{}, domain.NewError(domain.CodeInvalidRequest,
			"reviews_limit must be between 1 and %d", MaxReviewsLimit)
	}

	commentsLimit := DefaultCommentsLimit
	if opts.CommentsLimit != nil {
		commentsLimit = *opts.CommentsLimit
	}
	if commentsLimit < 0 || commentsLimit > MaxCommentsLimit {
		return Detail{}, domain.NewError(domain.CodeInvalidRequest,
			"comments_limit must be between 0 and %d", MaxCommentsLimit)
	}
	if commentsLimit == 0 && strings.TrimSpace(opts.CommentsCursor) != "" {
		return Detail{}, domain.NewError(domain.CodeInvalidRequest,
			"comments_cursor must not be set when comments_limit is 0")
	}

	reviews, err := s.reviews.ByTaskLimited(ctx, taskID, limit)
	if err != nil {
		return Detail{}, err
	}
	if reviews == nil {
		reviews = []domain.Review{}
	}
	for i := range reviews {
		if reviews[i].Findings == nil {
			reviews[i].Findings = []domain.ReviewFinding{}
		}
	}

	detail := Detail{
		Task:     task,
		Reviews:  reviews,
		Comments: []domain.TaskComment{},
	}
	if len(reviews) > 0 {
		detail.LastReview = &reviews[0]
	}

	if commentsLimit == 0 {
		return detail, nil
	}
	var cursor *postgres.Cursor
	if strings.TrimSpace(opts.CommentsCursor) != "" {
		parsed, err := postgres.ParseCursor(opts.CommentsCursor)
		if err != nil {
			return Detail{}, domain.NewError(domain.CodeInvalidRequest,
				"comments_cursor is invalid")
		}
		cursor = &parsed
	}
	page, err := s.comments.List(ctx, taskID, cursor, commentsLimit)
	if err != nil {
		return Detail{}, err
	}
	if page.Comments != nil {
		detail.Comments = page.Comments
	}
	if page.NextCursor != nil {
		next := page.NextCursor.String()
		detail.CommentsNextCursor = &next
	}
	return detail, nil
}

// ListFilter selects the tasks returned by List.
type ListFilter struct {
	// Statuses restricts the result to the given statuses.
	Statuses []domain.TaskStatus
	// ParentTaskID restricts the result to the subtasks of a task.
	ParentTaskID *domain.TaskID
	// OnlySubtasks restricts the result to tasks that have a parent.
	OnlySubtasks bool
	// Limit bounds the number of returned rows.
	Limit int
	// Cursor continues a previous page.
	Cursor *postgres.Cursor
}

// List returns a page of the tasks of the caller's project.
func (s *Service) List(ctx context.Context, principal *auth.Principal,
	filter ListFilter) ([]domain.Task, postgres.Cursor, error) {

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return nil, postgres.Cursor{}, err
	}
	return s.tasks.List(ctx, taskstore.ListFilter{
		ProjectID:    principal.ProjectID,
		Statuses:     filter.Statuses,
		ParentTaskID: filter.ParentTaskID,
		OnlySubtasks: filter.OnlySubtasks,
		Limit:        filter.Limit,
		Cursor:       filter.Cursor,
	})
}

// AddDependency records a dependency of a task.
//
// The dependency is rejected when it would create a cycle.
func (s *Service) AddDependency(ctx context.Context, principal *auth.Principal,
	taskID, dependsOn domain.TaskID) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeTasksCreate); err != nil {
		return domain.Task{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Task{}, fmt.Errorf("tasks: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// Both task rows are locked in a deterministic order. Two concurrent
	// dependency updates of the same pair would otherwise deadlock on the
	// foreign key checks of task_dependencies.
	locked, err := s.lockPair(ctx, tx, taskID, dependsOn)
	if err != nil {
		return domain.Task{}, err
	}
	task := locked[taskID]
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return domain.Task{}, err
	}

	if err := s.tasks.AddDependency(ctx, tx, taskID, dependsOn); err != nil {
		return domain.Task{}, err
	}

	// The new dependency may make the task ineligible for a claim.
	status := task.Status
	if task.Status == domain.TaskStatusReady {
		satisfied, err := s.dependenciesSatisfied(ctx, tx, taskID)
		if err != nil {
			return domain.Task{}, err
		}
		if !satisfied {
			status = domain.TaskStatusPending
		}
	}

	updated := task
	updated.Status = status
	updated, err = s.tasks.Update(ctx, tx, taskID, task.Revision, updated, taskstore.ContentChange)
	if err != nil {
		return domain.Task{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskUpdated,
		Data: map[string]any{
			"revision":         updated.Revision,
			"content_revision": updated.ContentRevision,
			"depends_on":       string(dependsOn),
		},
	}); err != nil {
		return domain.Task{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Task{}, fmt.Errorf("tasks: commit: %w", err)
	}
	return updated, nil
}

// RemoveDependency deletes a dependency of a task.
func (s *Service) RemoveDependency(ctx context.Context, principal *auth.Principal,
	taskID, dependsOn domain.TaskID) (domain.Task, error) {

	if err := principal.RequireScope(domain.ScopeTasksCreate); err != nil {
		return domain.Task{}, err
	}

	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return domain.Task{}, fmt.Errorf("tasks: begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	task, err := s.tasks.Lock(ctx, tx, taskID)
	if err != nil {
		return domain.Task{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return domain.Task{}, err
	}

	if err := s.tasks.RemoveDependency(ctx, tx, taskID, dependsOn); err != nil {
		return domain.Task{}, err
	}

	// A dependency mutation is a content change: both numbers grow,
	// exactly like AddDependency, so a run claimed afterwards binds to
	// the new content revision.
	updated := task
	updated, err = s.tasks.Update(ctx, tx, taskID, task.Revision, updated, taskstore.ContentChange)
	if err != nil {
		return domain.Task{}, err
	}

	if _, err := s.events.Append(ctx, tx, eventstore.Event{
		TaskID:  &updated.ID,
		AgentID: &principal.AgentID,
		Type:    eventstore.TypeTaskUpdated,
		Data: map[string]any{
			"revision":           updated.Revision,
			"content_revision":   updated.ContentRevision,
			"removed_dependency": string(dependsOn),
		},
	}); err != nil {
		return domain.Task{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return domain.Task{}, fmt.Errorf("tasks: commit: %w", err)
	}
	return updated, nil
}

// Dependencies returns the tasks the given task depends on.
func (s *Service) Dependencies(ctx context.Context, principal *auth.Principal,
	taskID domain.TaskID) ([]domain.TaskID, error) {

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
	return s.tasks.Dependencies(ctx, taskID)
}

// Diagnostics returns the scheduling diagnostics of a task.
//
// The diagnostics explain why a task cannot be claimed yet, including the
// managed-only reason. They never allocate a run (SPEC §9, §14).
func (s *Service) Diagnostics(ctx context.Context, principal *auth.Principal,
	taskID domain.TaskID) (taskstore.SchedulingDiagnostics, error) {

	if err := principal.RequireScope(domain.ScopeTasksRead); err != nil {
		return taskstore.SchedulingDiagnostics{}, err
	}
	task, err := s.tasks.Get(ctx, taskID)
	if err != nil {
		return taskstore.SchedulingDiagnostics{}, err
	}
	if err := principal.RequireProject(task.ProjectID); err != nil {
		return taskstore.SchedulingDiagnostics{}, err
	}

	diagnostics, err := s.tasks.Diagnostics(ctx, taskID, principal.Capabilities)
	if err != nil {
		return taskstore.SchedulingDiagnostics{}, err
	}

	// A managed-only task is not claimable by a universal client. The
	// reason is reported instead of silently hiding the task.
	if task.ExecutionPolicy == domain.ExecutionPolicyManaged &&
		!principal.HasCapability(domain.CapabilityManagedExecution) {
		diagnostics.ManagedOnly = true
		diagnostics.Ready = false
	}

	return diagnostics, nil
}

// buildTask validates a create request and builds the initial task.
func (s *Service) buildTask(principal *auth.Principal, req CreateRequest) (domain.Task, error) {
	task := domain.Task{
		ID:                   domain.NewTaskID(),
		Revision:             1,
		ContentRevision:      1,
		ProjectID:            principal.ProjectID,
		ParentTaskID:         req.ParentTaskID,
		Title:                strings.TrimSpace(req.Title),
		Instructions:         req.Instructions,
		AcceptanceCriteria:   req.AcceptanceCriteria,
		Status:               domain.TaskStatusPending,
		Priority:             req.Priority,
		RequiredCapabilities: req.RequiredCapabilities,
		ExecutionPolicy:      req.ExecutionPolicy,
		ReviewPolicy:         req.ReviewPolicy,
		WorkspaceMode:        req.WorkspaceMode,
		ExclusiveResources:   req.ExclusiveResources,
		MaxAttempts:          req.MaxAttempts,
		FailedAttempts:       0,
		LeaseSeconds:         req.LeaseSeconds,
		Context:              req.Context,
		GitProfileID:         req.GitProfileID,
		BaseCommit:           req.BaseCommit,
		AssignmentPolicy:     req.AssignmentPolicy,
		PreferredAgentID:     req.PreferredAgentID,
		PreferredUntil:       req.PreferredUntil,
		IntegrationManifest:  req.IntegrationManifest,
		CreatedBy:            principal.AgentID,
	}

	if task.ExecutionPolicy == "" {
		task.ExecutionPolicy = domain.ExecutionPolicyAny
	}
	if task.ReviewPolicy == "" {
		task.ReviewPolicy = domain.ReviewPolicyNone
	}
	if task.WorkspaceMode == "" {
		task.WorkspaceMode = domain.WorkspaceModeNone
	}
	if task.AssignmentPolicy == "" {
		task.AssignmentPolicy = domain.AssignmentPolicyAny
	}
	if task.MaxAttempts == 0 {
		task.MaxAttempts = DefaultMaxAttempts
	}
	if task.LeaseSeconds == 0 {
		task.LeaseSeconds = DefaultLeaseSeconds
	}

	if err := validateTask(&task); err != nil {
		return domain.Task{}, err
	}
	return task, nil
}

// initialStatus computes the status of a task that is being created.
//
// A task whose dependencies are all done is immediately ready, every other
// task starts pending (SPEC §12 DEP-001).
func (s *Service) initialStatus(ctx context.Context, tx pgx.Tx,
	dependencies []domain.TaskID) (domain.TaskStatus, error) {

	if len(dependencies) == 0 {
		return domain.TaskStatusReady, nil
	}
	for _, dependency := range dependencies {
		var status domain.TaskStatus
		err := tx.QueryRow(ctx, `SELECT status FROM tasks WHERE id = $1`,
			dependency).Scan(&status)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", domain.NewError(domain.CodeNotFound,
				"dependency %s does not exist", dependency)
		}
		if err != nil {
			return "", fmt.Errorf("tasks: read dependency status: %w", err)
		}
		if status != domain.TaskStatusDone {
			return domain.TaskStatusPending, nil
		}
	}
	return domain.TaskStatusReady, nil
}

// contentChanged reports whether any content field differs between two
// versions of a task.
//
// Every field accepted by UpdateRequest (except the concurrency and
// idempotency keys) is a content field: it belongs to the task brief or
// the execution contract a run snapshot binds to. Status, current run,
// fencing, failed attempts and lease data are lifecycle fields and never
// count here.
func contentChanged(before, after domain.Task) bool {
	if before.Title != after.Title || before.Instructions != after.Instructions ||
		before.Priority != after.Priority || before.MaxAttempts != after.MaxAttempts ||
		before.LeaseSeconds != after.LeaseSeconds || before.BaseCommit != after.BaseCommit ||
		before.ExecutionPolicy != after.ExecutionPolicy ||
		before.ReviewPolicy != after.ReviewPolicy ||
		before.WorkspaceMode != after.WorkspaceMode ||
		before.AssignmentPolicy != after.AssignmentPolicy {
		return true
	}
	if !slices.Equal(before.AcceptanceCriteria, after.AcceptanceCriteria) ||
		!slices.Equal(before.RequiredCapabilities, after.RequiredCapabilities) ||
		!slices.Equal(before.ExclusiveResources, after.ExclusiveResources) {
		return true
	}
	if !before.AvailableAt.Equal(after.AvailableAt) {
		return true
	}
	if len(before.Context) != 0 || len(after.Context) != 0 {
		if !reflect.DeepEqual(before.Context, after.Context) {
			return true
		}
	}
	if !reflect.DeepEqual(before.GitProfileID, after.GitProfileID) ||
		!reflect.DeepEqual(before.PreferredAgentID, after.PreferredAgentID) ||
		!reflect.DeepEqual(before.IntegrationManifest, after.IntegrationManifest) {
		return true
	}
	if !reflect.DeepEqual(before.PreferredUntil, after.PreferredUntil) {
		return true
	}
	return false
}

// applyUpdate applies the changed fields of a request to a task.
func applyUpdate(task *domain.Task, req UpdateRequest) {
	if req.Title != nil {
		task.Title = strings.TrimSpace(*req.Title)
	}
	if req.Instructions != nil {
		task.Instructions = *req.Instructions
	}
	if req.AcceptanceCriteria != nil {
		task.AcceptanceCriteria = req.AcceptanceCriteria
	}
	if req.Priority != nil {
		task.Priority = *req.Priority
	}
	if req.RequiredCapabilities != nil {
		task.RequiredCapabilities = req.RequiredCapabilities
	}
	if req.ExecutionPolicy != nil {
		task.ExecutionPolicy = *req.ExecutionPolicy
	}
	if req.ReviewPolicy != nil {
		task.ReviewPolicy = *req.ReviewPolicy
	}
	if req.WorkspaceMode != nil {
		task.WorkspaceMode = *req.WorkspaceMode
	}
	if req.ExclusiveResources != nil {
		task.ExclusiveResources = req.ExclusiveResources
	}
	if req.MaxAttempts != nil {
		task.MaxAttempts = *req.MaxAttempts
	}
	if req.AvailableAt != nil {
		task.AvailableAt = *req.AvailableAt
	}
	if req.Context != nil {
		task.Context = req.Context
	}
	if req.GitProfileID != nil {
		task.GitProfileID = req.GitProfileID
	}
	if req.BaseCommit != nil {
		task.BaseCommit = *req.BaseCommit
	}
	if req.AssignmentPolicy != nil {
		task.AssignmentPolicy = *req.AssignmentPolicy
	}
	if req.PreferredAgentID != nil {
		task.PreferredAgentID = req.PreferredAgentID
	}
	if req.PreferredUntil != nil {
		task.PreferredUntil = req.PreferredUntil
	}
	if req.IntegrationManifest != nil {
		task.IntegrationManifest = req.IntegrationManifest
	}
}

// validateTask checks the invariants of a task.
func validateTask(task *domain.Task) error {
	if strings.TrimSpace(task.Title) == "" {
		return domain.NewError(domain.CodeInvalidRequest, "title must not be empty")
	}
	if !task.ExecutionPolicy.Valid() {
		return domain.NewError(domain.CodeInvalidRequest,
			"unknown execution policy %q", task.ExecutionPolicy)
	}
	if !task.ReviewPolicy.Valid() {
		return domain.NewError(domain.CodeInvalidRequest,
			"unknown review policy %q", task.ReviewPolicy)
	}
	if !task.WorkspaceMode.Valid() {
		return domain.NewError(domain.CodeInvalidRequest,
			"unknown workspace mode %q", task.WorkspaceMode)
	}
	if !task.AssignmentPolicy.Valid() {
		return domain.NewError(domain.CodeInvalidRequest,
			"unknown assignment policy %q", task.AssignmentPolicy)
	}
	for _, capability := range task.RequiredCapabilities {
		if !capability.Valid() {
			return domain.NewError(domain.CodeInvalidRequest,
				"unknown capability %q", capability)
		}
	}
	if task.MaxAttempts < 1 {
		return domain.NewError(domain.CodeInvalidRequest,
			"max_attempts must be at least 1")
	}
	if task.LeaseSeconds < 1 {
		return domain.NewError(domain.CodeInvalidRequest,
			"lease_seconds must be at least 1")
	}
	if task.LeaseSeconds > MaxLeaseSeconds {
		return domain.NewError(domain.CodeInvalidRequest,
			"lease_seconds must not exceed %d", MaxLeaseSeconds)
	}
	if task.ExecutionPolicy == domain.ExecutionPolicyManaged &&
		!containsCapability(task.RequiredCapabilities, domain.CapabilityManagedExecution) {
		return domain.NewError(domain.CodeInvalidRequest,
			"a managed task requires the managed_execution capability")
	}
	return nil
}

// containsCapability reports whether the list contains the capability.
func containsCapability(have []domain.Capability, want domain.Capability) bool {
	for _, capability := range have {
		if capability == want {
			return true
		}
	}
	return false
}

// lockPair locks the rows of two tasks in a deterministic order.
func (s *Service) lockPair(ctx context.Context, tx pgx.Tx, first, second domain.TaskID) (
	map[domain.TaskID]domain.Task, error) {

	ids := []domain.TaskID{first, second}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })

	locked := make(map[domain.TaskID]domain.Task, len(ids))
	for _, id := range ids {
		task, err := s.tasks.Lock(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		locked[id] = task
	}
	return locked, nil
}

// dependenciesSatisfied reports whether every dependency of the task is done.
func (s *Service) dependenciesSatisfied(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID) (bool, error) {

	rows, err := tx.Query(ctx,
		`SELECT t.status FROM task_dependencies d
		 JOIN tasks t ON t.id = d.depends_on_id
		 WHERE d.task_id = $1`, taskID)
	if err != nil {
		return false, fmt.Errorf("tasks: read dependencies: %w", err)
	}
	defer rows.Close()

	satisfied := true
	for rows.Next() {
		var status domain.TaskStatus
		if err := rows.Scan(&status); err != nil {
			return false, fmt.Errorf("tasks: scan dependency status: %w", err)
		}
		if status != domain.TaskStatusDone {
			satisfied = false
		}
	}
	if err := rows.Err(); err != nil {
		return false, fmt.Errorf("tasks: iterate dependencies: %w", err)
	}
	return satisfied, nil
}

// parentOrEmpty renders an optional task identifier.
func parentOrEmpty(id *domain.TaskID) string {
	if id == nil {
		return ""
	}
	return string(*id)
}

// dependencyIDs renders a list of task identifiers.
func dependencyIDs(ids []domain.TaskID) []string {
	out := make([]string, 0, len(ids))
	for _, id := range ids {
		out = append(out, string(id))
	}
	return out
}
