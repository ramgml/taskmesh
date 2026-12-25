// Package taskstore implements the task and dependency repositories on
// PostgreSQL.
//
// The repositories are persistence only: they do not decide whether a state
// transition is allowed. State rules live in the service layer, the
// repositories only guarantee that the stored state is consistent and that
// concurrent writers cannot corrupt it.
package taskstore

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
)

// Repository is the task persistence.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository creates a task repository on the given pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// UpdateIntent classifies a task update for the content revision counter.
//
// Revision (lifecycle version) grows on every update. ContentRevision
// grows only for a ContentChange; a LifecycleOnly update leaves the
// content identity untouched, so a run snapshot and a review keep binding
// to the same content version across state transitions. The intent is
// computed by the service layer from the actual field diff; the store
// never trusts a client supplied content revision.
type UpdateIntent int

const (
	// LifecycleOnly updates state/runtime fields only.
	LifecycleOnly UpdateIntent = iota
	// ContentChange updates at least one content field.
	ContentChange
)

// Create stores a new task and returns the stored revision.
//
// The task is created with status pending; the transition to ready happens
// in the service layer once the dependencies are resolved.
func (r *Repository) Create(ctx context.Context, task domain.Task) (domain.Task, error) {
	return r.create(ctx, r.pool, task)
}

// CreateTx stores a new task inside an open transaction.
//
// The service layer needs the task and its dependency edges in one
// transaction: a rejected dependency must not leave a half created task
// behind.
func (r *Repository) CreateTx(ctx context.Context, tx pgx.Tx, task domain.Task) (domain.Task, error) {
	return r.create(ctx, tx, task)
}

// create stores a new task through the given querier.
func (r *Repository) create(ctx context.Context, q querier, task domain.Task) (domain.Task, error) {
	criteria, err := json.Marshal(orEmptyStrings(task.AcceptanceCriteria))
	if err != nil {
		return domain.Task{}, fmt.Errorf("taskstore: encode acceptance criteria: %w", err)
	}
	contextJSON, err := json.Marshal(orEmptyMap(task.Context))
	if err != nil {
		return domain.Task{}, fmt.Errorf("taskstore: encode context: %w", err)
	}
	manifest, err := json.Marshal(task.IntegrationManifest)
	if err != nil {
		return domain.Task{}, fmt.Errorf("taskstore: encode integration manifest: %w", err)
	}
	if task.ContentRevision < 1 {
		task.ContentRevision = 1
	}

	row := q.QueryRow(ctx,
		`INSERT INTO tasks (
			id, project_id, parent_task_id, title, instructions, acceptance_criteria,
			status, priority, required_capabilities, execution_policy, review_policy,
			workspace_mode, exclusive_resources, max_attempts, lease_seconds,
			available_at, context, git_profile_id, base_commit, integration_manifest,
			assignment_policy, preferred_agent_id, preferred_until, created_by, content_revision)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15,
			COALESCE($16::timestamptz, now()), $17, $18, NULLIF($19, ''), $20, $21, $22, $23, $24, $25)
		 RETURNING `+Columns,
		task.ID, task.ProjectID, task.ParentTaskID, task.Title, task.Instructions, criteria,
		string(task.Status), task.Priority, capabilityStrings(task.RequiredCapabilities),
		string(task.ExecutionPolicy), string(task.ReviewPolicy), string(task.WorkspaceMode),
		orEmptyStrings(task.ExclusiveResources), task.MaxAttempts, task.LeaseSeconds,
		nullTime(task.AvailableAt), contextJSON, task.GitProfileID, task.BaseCommit, manifest,
		string(task.AssignmentPolicy), task.PreferredAgentID, task.PreferredUntil, task.CreatedBy,
		task.ContentRevision)

	return scanTask(row)
}

// Get returns the task with the given identifier.
func (r *Repository) Get(ctx context.Context, id domain.TaskID) (domain.Task, error) {
	return scanTask(r.pool.QueryRow(ctx,
		`SELECT `+Columns+` FROM tasks WHERE id = $1`, id))
}

// GetTx returns the task with the given identifier inside an open
// transaction.
//
// A service must never read through the pool while it holds a transaction:
// the pool could be exhausted by the waiting transactions and the read
// would deadlock with them.
func (r *Repository) GetTx(ctx context.Context, tx pgx.Tx, id domain.TaskID) (domain.Task, error) {
	return scanTask(tx.QueryRow(ctx,
		`SELECT `+Columns+` FROM tasks WHERE id = $1`, id))
}

// Lock returns the task with the given identifier and locks its row until the
// end of the transaction.
//
// The lock serializes the concurrent writers of a single task: claim,
// takeover and every run mutation (SPEC §10, §14).
func (r *Repository) Lock(ctx context.Context, tx pgx.Tx, id domain.TaskID) (domain.Task, error) {
	return scanTask(tx.QueryRow(ctx,
		`SELECT `+Columns+` FROM tasks WHERE id = $1 FOR UPDATE`, id))
}

// Update writes the mutable fields of a task under optimistic concurrency
// control.
//
// The caller passes the revision it has read. When the stored revision has
// moved on, the update is rejected with domain.ErrRevisionConflict and
// nothing is written (SPEC §13, ACC-011). The lifecycle revision grows on
// every successful update; the content revision grows only when the
// caller classifies the update as ContentChange, decided from the actual
// field diff under the same row lock (a client supplied content revision
// is never trusted).
func (r *Repository) Update(ctx context.Context, tx pgx.Tx, id domain.TaskID,
	expectedRevision int64, task domain.Task, intent UpdateIntent) (domain.Task, error) {

	criteria, err := json.Marshal(orEmptyStrings(task.AcceptanceCriteria))
	if err != nil {
		return domain.Task{}, fmt.Errorf("taskstore: encode acceptance criteria: %w", err)
	}
	contextJSON, err := json.Marshal(orEmptyMap(task.Context))
	if err != nil {
		return domain.Task{}, fmt.Errorf("taskstore: encode context: %w", err)
	}
	manifest, err := json.Marshal(task.IntegrationManifest)
	if err != nil {
		return domain.Task{}, fmt.Errorf("taskstore: encode integration manifest: %w", err)
	}

	row := tx.QueryRow(ctx,
		`UPDATE tasks SET
			revision = revision + 1,
			content_revision = content_revision + CASE WHEN $25 THEN 1 ELSE 0 END,
			title = $3,
			instructions = $4,
			acceptance_criteria = $5,
			priority = $6,
			required_capabilities = $7,
			execution_policy = $8,
			review_policy = $9,
			workspace_mode = $10,
			exclusive_resources = $11,
			max_attempts = $12,
			available_at = $13,
			context = $14,
			git_profile_id = $15,
			base_commit = NULLIF($16, ''),
			integration_manifest = $17,
			assignment_policy = $18,
			preferred_agent_id = $19,
			preferred_until = $20,
			status = $21,
			failed_attempts = $22,
			current_run_id = $23,
			fencing_seq = $24,
			updated_at = now()
		 WHERE id = $1 AND revision = $2
		 RETURNING `+Columns,
		id, expectedRevision, task.Title, task.Instructions, criteria, task.Priority,
		capabilityStrings(task.RequiredCapabilities), string(task.ExecutionPolicy),
		string(task.ReviewPolicy), string(task.WorkspaceMode),
		orEmptyStrings(task.ExclusiveResources), task.MaxAttempts, task.AvailableAt,
		contextJSON, task.GitProfileID, task.BaseCommit, manifest,
		string(task.AssignmentPolicy), task.PreferredAgentID, task.PreferredUntil,
		string(task.Status), task.FailedAttempts, task.CurrentRunID, int64(task.FencingSeq),
		intent == ContentChange)

	updated, err := scanTask(row)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			// The row exists but its revision moved on, or the task is
			// gone. The distinction matters for the caller.
			return domain.Task{}, r.revisionConflict(ctx, tx, id, expectedRevision)
		}
		return domain.Task{}, err
	}
	return updated, nil
}

// revisionConflict distinguishes a stale revision from a missing task.
func (r *Repository) revisionConflict(ctx context.Context, tx pgx.Tx,
	id domain.TaskID, expectedRevision int64) error {

	var current, currentContent int64
	err := tx.QueryRow(ctx,
		`SELECT revision, content_revision FROM tasks WHERE id = $1`, id).
		Scan(&current, &currentContent)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.ErrNotFound
	}
	if err != nil {
		return fmt.Errorf("taskstore: read revision: %w", err)
	}
	return domain.NewError(domain.CodeRevisionConflict,
		"task %s has revision %d, expected %d", id, current, expectedRevision).
		WithDetail("current_revision", current).
		WithDetail("current_content_revision", currentContent).
		WithDetail("expected_revision", expectedRevision)
}

// ListFilter selects and orders tasks.
type ListFilter struct {
	// ProjectID restricts the result to a single project.
	ProjectID domain.ProjectID
	// Statuses restricts the result to the given statuses. Empty means
	// every status.
	Statuses []domain.TaskStatus
	// ParentTaskID restricts the result to the subtasks of a task.
	ParentTaskID *domain.TaskID
	// OnlySubtasks restricts the result to tasks that have a parent.
	OnlySubtasks bool
	// AgentID restricts the result to tasks the agent may execute.
	AgentID *domain.AgentID
	// Limit bounds the number of returned rows.
	Limit int
	// Cursor continues a previous page.
	Cursor *postgres.Cursor
}

// DefaultLimit is the page size used when the caller does not set one.
const DefaultLimit = 50

// MaxLimit is the largest page size a caller may request.
const MaxLimit = 500

// List returns a page of tasks.
//
// The pagination is keyset based on (created_at, id), so concurrent inserts
// never move the already delivered rows into the next page.
func (r *Repository) List(ctx context.Context, filter ListFilter) ([]domain.Task, postgres.Cursor, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = DefaultLimit
	}
	if limit > MaxLimit {
		limit = MaxLimit
	}

	args := []any{}
	where := []string{"TRUE"}

	add := func(clause string, value any) {
		args = append(args, value)
		where = append(where, fmt.Sprintf(clause, len(args)))
	}

	if filter.ProjectID != "" {
		add("project_id = $%d", filter.ProjectID)
	}
	if len(filter.Statuses) > 0 {
		values := make([]string, 0, len(filter.Statuses))
		for _, status := range filter.Statuses {
			values = append(values, string(status))
		}
		add("status = ANY($%d::text[])", values)
	}
	if filter.ParentTaskID != nil {
		add("parent_task_id = $%d", *filter.ParentTaskID)
	}
	if filter.OnlySubtasks {
		where = append(where, "parent_task_id IS NOT NULL")
	}
	if filter.AgentID != nil {
		add("(required_capabilities <@ (SELECT capabilities FROM agents WHERE id = $%d))",
			*filter.AgentID)
	}
	if filter.Cursor != nil {
		args = append(args, filter.Cursor.CreatedAt, filter.Cursor.ID)
		where = append(where, fmt.Sprintf(
			"(created_at, id) > ($%d::timestamptz, $%d::uuid)", len(args)-1, len(args)))
	}

	query := `SELECT ` + Columns + ` FROM tasks WHERE ` +
		joinClauses(where, " AND ") +
		` ORDER BY created_at ASC, id ASC LIMIT $` + fmt.Sprint(len(args)+1)
	args = append(args, limit+1)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, postgres.Cursor{}, fmt.Errorf("taskstore: list tasks: %w", err)
	}
	defer rows.Close()

	tasks := make([]domain.Task, 0, limit)
	for rows.Next() {
		task, err := scanTaskRow(rows)
		if err != nil {
			return nil, postgres.Cursor{}, err
		}
		tasks = append(tasks, task)
	}
	if err := rows.Err(); err != nil {
		return nil, postgres.Cursor{}, fmt.Errorf("taskstore: iterate tasks: %w", err)
	}

	var next postgres.Cursor
	if len(tasks) > limit {
		tasks = tasks[:limit]
		last := tasks[len(tasks)-1]
		next = postgres.Cursor{CreatedAt: last.CreatedAt, ID: string(last.ID)}
	}
	return tasks, next, nil
}

// SchedulingDiagnostics explains why a task is or is not eligible for a
// claim.
type SchedulingDiagnostics struct {
	// Ready reports whether the task can be claimed right now.
	Ready bool `json:"ready"`
	// BlockedBy lists the tasks that still have to be completed.
	BlockedBy []domain.TaskID `json:"blocked_by"`
	// AvailableAt is the moment the task becomes eligible.
	AvailableAt time.Time `json:"available_at"`
	// UnmetCapabilities lists the capabilities the caller is missing.
	UnmetCapabilities []domain.Capability `json:"unmet_capabilities"`
	// ManagedOnly reports that the task requires a managed runner and the
	// caller cannot execute it.
	ManagedOnly bool `json:"managed_only"`
}

// Diagnostics returns the scheduling diagnostics of a task.
//
// The availability check uses the database clock, never the clock of the
// caller (SPEC §14 LEASE-001).
func (r *Repository) Diagnostics(ctx context.Context, id domain.TaskID,
	agentCapabilities []domain.Capability) (SchedulingDiagnostics, error) {

	task, err := r.Get(ctx, id)
	if err != nil {
		return SchedulingDiagnostics{}, err
	}

	rows, err := r.pool.Query(ctx,
		`SELECT d.depends_on_id FROM task_dependencies d
		 JOIN tasks t ON t.id = d.depends_on_id
		 WHERE d.task_id = $1 AND t.status <> 'done'
		 ORDER BY d.depends_on_id`, id)
	if err != nil {
		return SchedulingDiagnostics{}, fmt.Errorf("taskstore: diagnostics: %w", err)
	}
	defer rows.Close()

	diagnostics := SchedulingDiagnostics{
		AvailableAt:       task.AvailableAt,
		BlockedBy:         []domain.TaskID{},
		UnmetCapabilities: []domain.Capability{},
	}
	for rows.Next() {
		var blocker domain.TaskID
		if err := rows.Scan(&blocker); err != nil {
			return SchedulingDiagnostics{}, fmt.Errorf("taskstore: scan blocker: %w", err)
		}
		diagnostics.BlockedBy = append(diagnostics.BlockedBy, blocker)
	}
	if err := rows.Err(); err != nil {
		return SchedulingDiagnostics{}, fmt.Errorf("taskstore: iterate blockers: %w", err)
	}

	for _, required := range task.RequiredCapabilities {
		if !containsCapability(agentCapabilities, required) {
			diagnostics.UnmetCapabilities = append(diagnostics.UnmetCapabilities, required)
		}
	}

	var available bool
	if err := r.pool.QueryRow(ctx,
		`SELECT available_at <= now() FROM tasks WHERE id = $1`, id).Scan(&available); err != nil {
		return SchedulingDiagnostics{}, fmt.Errorf("taskstore: read availability: %w", err)
	}

	diagnostics.Ready = len(diagnostics.BlockedBy) == 0 &&
		len(diagnostics.UnmetCapabilities) == 0 &&
		available
	return diagnostics, nil
}

// AddDependency records that a task depends on another task.
//
// The dependency is rejected when it would introduce a cycle.
func (r *Repository) AddDependency(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID, dependsOn domain.TaskID) error {

	if taskID == dependsOn {
		return domain.NewError(domain.CodeDependencyCycle, "a task cannot depend on itself")
	}

	cycle, err := r.hasCycle(ctx, tx, taskID, dependsOn)
	if err != nil {
		return err
	}
	if cycle {
		return domain.NewError(domain.CodeDependencyCycle,
			"dependency %s -> %s would create a cycle", taskID, dependsOn)
	}

	_, err = tx.Exec(ctx,
		`INSERT INTO task_dependencies (task_id, depends_on_id) VALUES ($1, $2)
		 ON CONFLICT DO NOTHING`, taskID, dependsOn)
	if err != nil {
		return fmt.Errorf("taskstore: add dependency: %w", err)
	}
	return nil
}

// RemoveDependency deletes a dependency record.
func (r *Repository) RemoveDependency(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID, dependsOn domain.TaskID) error {

	tag, err := tx.Exec(ctx,
		`DELETE FROM task_dependencies WHERE task_id = $1 AND depends_on_id = $2`,
		taskID, dependsOn)
	if err != nil {
		return fmt.Errorf("taskstore: remove dependency: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return domain.ErrNotFound
	}
	return nil
}

// Dependencies returns the tasks the given task depends on.
func (r *Repository) Dependencies(ctx context.Context, taskID domain.TaskID) ([]domain.TaskID, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT depends_on_id FROM task_dependencies WHERE task_id = $1
		 ORDER BY depends_on_id`, taskID)
	if err != nil {
		return nil, fmt.Errorf("taskstore: dependencies: %w", err)
	}
	defer rows.Close()

	dependencies := make([]domain.TaskID, 0)
	for rows.Next() {
		var id domain.TaskID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("taskstore: scan dependency: %w", err)
		}
		dependencies = append(dependencies, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("taskstore: iterate dependencies: %w", err)
	}
	return dependencies, nil
}

// DependentsTx returns the tasks that depend on the given task inside an
// open transaction.
//
// The propagation service needs the dependents of a task in the same
// transaction as the terminal transition, so it cannot use the pool based
// read.
func (r *Repository) DependentsTx(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID) ([]domain.TaskID, error) {

	rows, err := tx.Query(ctx,
		`SELECT task_id FROM task_dependencies WHERE depends_on_id = $1
		 ORDER BY task_id`, taskID)
	if err != nil {
		return nil, fmt.Errorf("taskstore: dependents: %w", err)
	}
	defer rows.Close()

	dependents := make([]domain.TaskID, 0)
	for rows.Next() {
		var id domain.TaskID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("taskstore: scan dependent: %w", err)
		}
		dependents = append(dependents, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("taskstore: iterate dependents: %w", err)
	}
	return dependents, nil
}

// DependenciesTx returns the tasks the given task depends on inside an open
// transaction.
func (r *Repository) DependenciesTx(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID) ([]domain.TaskID, error) {

	rows, err := tx.Query(ctx,
		`SELECT depends_on_id FROM task_dependencies WHERE task_id = $1
		 ORDER BY depends_on_id`, taskID)
	if err != nil {
		return nil, fmt.Errorf("taskstore: dependencies: %w", err)
	}
	defer rows.Close()

	dependencies := make([]domain.TaskID, 0)
	for rows.Next() {
		var id domain.TaskID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("taskstore: scan dependency: %w", err)
		}
		dependencies = append(dependencies, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("taskstore: iterate dependencies: %w", err)
	}
	return dependencies, nil
}

// Dependents returns the tasks that depend on the given task.
func (r *Repository) Dependents(ctx context.Context, taskID domain.TaskID) ([]domain.TaskID, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT task_id FROM task_dependencies WHERE depends_on_id = $1
		 ORDER BY task_id`, taskID)
	if err != nil {
		return nil, fmt.Errorf("taskstore: dependents: %w", err)
	}
	defer rows.Close()

	dependents := make([]domain.TaskID, 0)
	for rows.Next() {
		var id domain.TaskID
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("taskstore: scan dependent: %w", err)
		}
		dependents = append(dependents, id)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("taskstore: iterate dependents: %w", err)
	}
	return dependents, nil
}

// hasCycle reports whether adding the dependency taskID -> dependsOn would
// create a cycle.
//
// The check walks the dependency graph upwards from dependsOn: if the graph
// already reaches taskID, the new edge closes a cycle.
func (r *Repository) hasCycle(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID, dependsOn domain.TaskID) (bool, error) {

	rows, err := tx.Query(ctx,
		`WITH RECURSIVE reachable (id) AS (
			SELECT $1::uuid
			UNION
			SELECT d.depends_on_id FROM task_dependencies d
			JOIN reachable r ON d.task_id = r.id
		 )
		 SELECT EXISTS (SELECT 1 FROM reachable WHERE id = $2::uuid)`,
		dependsOn, taskID)
	if err != nil {
		return false, fmt.Errorf("taskstore: cycle check: %w", err)
	}
	defer rows.Close()

	if !rows.Next() {
		return false, fmt.Errorf("taskstore: cycle check: no result")
	}
	var cycle bool
	if err := rows.Scan(&cycle); err != nil {
		return false, fmt.Errorf("taskstore: scan cycle: %w", err)
	}
	return cycle, nil
}

// Columns is the column list of a task row.
const Columns = `id, revision, content_revision, project_id, parent_task_id, title, instructions,
	acceptance_criteria, status, priority, required_capabilities, execution_policy,
	review_policy, workspace_mode, exclusive_resources, max_attempts, failed_attempts,
	lease_seconds, available_at, current_run_id, fencing_seq, context, git_profile_id,
	base_commit, integration_manifest, assignment_policy, preferred_agent_id,
	preferred_until, created_by, created_at, updated_at`

func scanTask(row pgx.Row) (domain.Task, error) {
	task, err := scanTaskRow(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.Task{}, domain.ErrNotFound
	}
	return task, err
}

// ScanTaskRow scans a task row.
//
// The function is exported so that a service can read a locked task row with
// the very same mapping as the repository.
func ScanTaskRow(row rowScanner) (domain.Task, error) {
	return scanTaskRow(row)
}

type rowScanner interface {
	Scan(dest ...any) error
}

func scanTaskRow(row rowScanner) (domain.Task, error) {
	var (
		task       domain.Task
		criteria   []byte
		contextRaw []byte
		manifest   []byte
		status     string
		policy     string
		review     string
		workspace  string
		assignment string
		capability []string
		resources  []string
		parentID   *string
		profileID  *string
		baseCommit *string
		preferred  *string
	)

	err := row.Scan(
		&task.ID, &task.Revision, &task.ContentRevision, &task.ProjectID, &parentID, &task.Title,
		&task.Instructions, &criteria, &status, &task.Priority,
		&capability, &policy, &review, &workspace, &resources, &task.MaxAttempts,
		&task.FailedAttempts, &task.LeaseSeconds, &task.AvailableAt,
		&task.CurrentRunID, &task.FencingSeq, &contextRaw, &profileID,
		&baseCommit, &manifest, &assignment, &preferred,
		&task.PreferredUntil, &task.CreatedBy, &task.CreatedAt, &task.UpdatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return domain.Task{}, domain.ErrNotFound
		}
		return domain.Task{}, fmt.Errorf("taskstore: scan task: %w", err)
	}

	task.Status = domain.TaskStatus(status)
	task.ExecutionPolicy = domain.ExecutionPolicy(policy)
	task.ReviewPolicy = domain.ReviewPolicy(review)
	task.WorkspaceMode = domain.WorkspaceMode(workspace)
	task.AssignmentPolicy = domain.AssignmentPolicy(assignment)
	task.RequiredCapabilities = capabilitiesFrom(capability)
	task.ExclusiveResources = resources
	if parentID != nil {
		id := domain.TaskID(*parentID)
		task.ParentTaskID = &id
	}
	if profileID != nil {
		id := domain.GitProfileID(*profileID)
		task.GitProfileID = &id
	}
	if baseCommit != nil {
		task.BaseCommit = *baseCommit
	}
	if preferred != nil {
		id := domain.AgentID(*preferred)
		task.PreferredAgentID = &id
	}

	if len(criteria) > 0 {
		if err := json.Unmarshal(criteria, &task.AcceptanceCriteria); err != nil {
			return domain.Task{}, fmt.Errorf("taskstore: decode acceptance criteria: %w", err)
		}
	}
	if len(contextRaw) > 0 {
		if err := json.Unmarshal(contextRaw, &task.Context); err != nil {
			return domain.Task{}, fmt.Errorf("taskstore: decode context: %w", err)
		}
	}
	if len(manifest) > 0 && string(manifest) != "null" {
		var decoded domain.IntegrationManifest
		if err := json.Unmarshal(manifest, &decoded); err != nil {
			return domain.Task{}, fmt.Errorf("taskstore: decode integration manifest: %w", err)
		}
		task.IntegrationManifest = &decoded
	}
	return task, nil
}

func capabilityStrings(capabilities []domain.Capability) []string {
	out := make([]string, 0, len(capabilities))
	for _, capability := range capabilities {
		out = append(out, string(capability))
	}
	return out
}

func capabilitiesFrom(values []string) []domain.Capability {
	out := make([]domain.Capability, 0, len(values))
	for _, value := range values {
		out = append(out, domain.Capability(value))
	}
	return out
}

func containsCapability(have []domain.Capability, want domain.Capability) bool {
	for _, capability := range have {
		if capability == want {
			return true
		}
	}
	return false
}

func orEmptyStrings(values []string) []string {
	if values == nil {
		return []string{}
	}
	return values
}

func orEmptyMap(values map[string]any) map[string]any {
	if values == nil {
		return map[string]any{}
	}
	return values
}

func nullTime(value time.Time) *time.Time {
	if value.IsZero() {
		return nil
	}
	return &value
}

func joinClauses(clauses []string, sep string) string {
	result := ""
	for i, clause := range clauses {
		if i > 0 {
			result += sep
		}
		result += clause
	}
	return result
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

// querier is the common part of a pool and a transaction.
type querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}
