// Package source reads the TaskMesh observer views and owns the durable
// observer read cursor.
//
// The observer never reads TaskMesh tables directly (OBS-012): every query in
// this package targets one of the five views in migrations/00004 (extended
// by 00006 with content_revision). The package
// is read-only with one exception: observer_state.read_cursor is the single
// durable position of the TaskMesh audit stream (STORE-019, EVT-013).
package source

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgtype"
)

// Querier is the subset of pgx used by the reader. Both *pgxpool.Pool and
// pgx.Tx satisfy it (OBS-012e: one pool reads views and writes the outbox).
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// ProvenanceEventTypes are the status-producing audit event types of
// EVT-001b.
var ProvenanceEventTypes = []string{
	"task.completed",
	"task.failed",
	"task.blocked",
	"task.cancelled",
	"task.reviewed",
}

// ReconcileStatuses are the TaskMesh statuses snapshot reconciliation
// materializes.
var ReconcileStatuses = []string{"review", "failed", "blocked", "cancelled", "done"}

// Project is one row of observer_project_metadata.
type Project struct {
	ID   uuid.UUID
	Name string
}

// Task is one row of observer_task_metadata. Revision is the lifecycle
// version; ContentRevision is the content identity. The two scales are
// never compared with each other or with a run content token.
type Task struct {
	ID              uuid.UUID
	ProjectID       uuid.UUID
	Title           string
	Status          string
	Revision        int64
	ContentRevision int64
	UpdatedAt       time.Time
	CurrentRunID    *uuid.UUID
	BaseCommit      *string
	ReviewPolicy    string
}

// Run is one row of observer_run_metadata. RunTaskRevision is the legacy
// wire name of the run content token; ContentRevision is the same value
// under its explicit name (observer_run_metadata.run_content_revision).
type Run struct {
	ID              uuid.UUID
	TaskID          uuid.UUID
	RunTaskRevision int64
	ContentRevision int64
	Attempt         int32
	Status          string
	StartedAt       time.Time
	FinishedAt      *time.Time
}

// GitResult is one row of observer_run_git_metadata.
type GitResult struct {
	RunID        uuid.UUID
	BaseCommit   string
	HeadCommit   string
	ResultRef    string
	GitProfileID *uuid.UUID
}

// AuditRecord is one row of observer_event_metadata.
type AuditRecord struct {
	SourceCursor    int64
	TaskID          *uuid.UUID
	RunID           *uuid.UUID
	Type            string
	ResultingStatus *string
	CreatedAt       time.Time
}

// Reader reads the TaskMesh views.
type Reader struct {
	schema string
}

// NewReader creates a reader over the five observer views. An empty schema
// means the default "public" schema.
func NewReader(schema string) *Reader {
	if schema == "" {
		schema = "public"
	}
	return &Reader{schema: schema}
}

// View renders a quoted, schema-qualified view name.
func (r *Reader) View(name string) string {
	return pgx.Identifier{r.schema, name}.Sanitize()
}

// Project reads one project.
func (r *Reader) Project(ctx context.Context, q Querier, id uuid.UUID) (*Project, error) {
	row := q.QueryRow(ctx,
		"SELECT id, name FROM "+r.View("observer_project_metadata")+" WHERE id = $1", id)

	var project Project
	var projectID pgtype.UUID
	if err := row.Scan(&projectID, &project.Name); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("source: read project %s: %w", id, err)
	}
	project.ID = uuidValue(projectID)
	return &project, nil
}

// Task reads one task.
func (r *Reader) Task(ctx context.Context, q Querier, id uuid.UUID) (*Task, error) {
	row := q.QueryRow(ctx,
		"SELECT id, project_id, title, status, revision, updated_at, current_run_id, base_commit, review_policy, content_revision "+
			"FROM "+r.View("observer_task_metadata")+" WHERE id = $1", id)

	task, err := scanTask(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("source: read task %s: %w", id, err)
	}
	return task, nil
}

// SucceededRuns reads the succeeded runs of a task ordered per OBS-012c.
func (r *Reader) SucceededRuns(ctx context.Context, q Querier, taskID uuid.UUID) ([]Run, error) {
	rows, err := q.Query(ctx,
		"SELECT id, task_id, run_task_revision, attempt, status, started_at, finished_at, run_content_revision "+
			"FROM "+r.View("observer_run_metadata")+
			" WHERE task_id = $1 AND status = 'succeeded'"+
			" ORDER BY attempt DESC, finished_at DESC NULLS LAST, started_at DESC NULLS LAST, id DESC",
		taskID)
	if err != nil {
		return nil, fmt.Errorf("source: read runs of task %s: %w", taskID, err)
	}
	defer rows.Close()

	var runs []Run
	for rows.Next() {
		run, err := scanRun(rows)
		if err != nil {
			return nil, fmt.Errorf("source: scan run of task %s: %w", taskID, err)
		}
		runs = append(runs, *run)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("source: read runs of task %s: %w", taskID, err)
	}
	return runs, nil
}

// Run reads one run.
func (r *Reader) Run(ctx context.Context, q Querier, id uuid.UUID) (*Run, error) {
	row := q.QueryRow(ctx,
		"SELECT id, task_id, run_task_revision, attempt, status, started_at, finished_at, run_content_revision "+
			"FROM "+r.View("observer_run_metadata")+" WHERE id = $1", id)

	run, err := scanRun(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		return nil, fmt.Errorf("source: read run %s: %w", id, err)
	}
	return run, nil
}

// GitResult reads the git metadata of a run. A run without a git result is
// not an error: (nil, nil) is returned.
func (r *Reader) GitResult(ctx context.Context, q Querier, runID uuid.UUID) (*GitResult, error) {
	row := q.QueryRow(ctx,
		"SELECT run_id, base_commit, head_commit, result_ref, git_profile_id "+
			"FROM "+r.View("observer_run_git_metadata")+" WHERE run_id = $1", runID)

	var result GitResult
	var runIdentifier, profileIdentifier pgtype.UUID
	if err := row.Scan(&runIdentifier, &result.BaseCommit, &result.HeadCommit, &result.ResultRef, &profileIdentifier); err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("source: read git result of run %s: %w", runID, err)
	}
	result.RunID = uuidValue(runIdentifier)
	if profileIdentifier.Valid {
		profile := uuidValue(profileIdentifier)
		result.GitProfileID = &profile
	}
	return &result, nil
}

// Provenance returns the latest (source_cursor DESC) status-producing audit
// record of the task whose resulting_status equals status (EVT-001b). It
// returns (nil, nil) when no such record exists.
func (r *Reader) Provenance(ctx context.Context, q Querier, taskID uuid.UUID, status string) (*AuditRecord, error) {
	row := q.QueryRow(ctx,
		"SELECT source_cursor, task_id, run_id, type, resulting_status, created_at "+
			"FROM "+r.View("observer_event_metadata")+
			" WHERE task_id = $1 AND type = ANY($2) AND resulting_status = $3"+
			" ORDER BY source_cursor DESC LIMIT 1",
		taskID, ProvenanceEventTypes, status)

	record, err := scanAuditRecord(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("source: read provenance of task %s: %w", taskID, err)
	}
	return record, nil
}

// AuditAfter reads up to limit audit records after the given source cursor.
func (r *Reader) AuditAfter(ctx context.Context, q Querier, cursor int64, limit int) ([]AuditRecord, error) {
	rows, err := q.Query(ctx,
		"SELECT source_cursor, task_id, run_id, type, resulting_status, created_at "+
			"FROM "+r.View("observer_event_metadata")+
			" WHERE source_cursor > $1 ORDER BY source_cursor LIMIT $2", cursor, limit)
	if err != nil {
		return nil, fmt.Errorf("source: read audit stream after %d: %w", cursor, err)
	}
	defer rows.Close()

	var records []AuditRecord
	for rows.Next() {
		record, err := scanAuditRecord(rows)
		if err != nil {
			return nil, fmt.Errorf("source: scan audit record: %w", err)
		}
		records = append(records, *record)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("source: read audit stream after %d: %w", cursor, err)
	}
	return records, nil
}

// AuditMax returns the highest TaskMesh audit cursor, or 0 for an empty
// stream.
func (r *Reader) AuditMax(ctx context.Context, q Querier) (int64, error) {
	var max int64
	if err := q.QueryRow(ctx,
		"SELECT coalesce(max(source_cursor), 0) FROM "+r.View("observer_event_metadata")).Scan(&max); err != nil {
		return 0, fmt.Errorf("source: read max audit cursor: %w", err)
	}
	return max, nil
}

// TasksPage reads one keyset page of tasks in the given statuses ordered by
// (updated_at, id).
func (r *Reader) TasksPage(ctx context.Context, q Querier, statuses []string,
	afterUpdatedAt time.Time, afterID uuid.UUID, limit int) ([]Task, error) {
	rows, err := q.Query(ctx,
		"SELECT id, project_id, title, status, revision, updated_at, current_run_id, base_commit, review_policy, content_revision "+
			"FROM "+r.View("observer_task_metadata")+
			" WHERE status = ANY($1)"+
			"   AND (updated_at > $2 OR (updated_at = $2 AND id > $3))"+
			" ORDER BY updated_at, id LIMIT $4",
		statuses, afterUpdatedAt, afterID, limit)
	if err != nil {
		return nil, fmt.Errorf("source: read task page: %w", err)
	}
	defer rows.Close()

	var tasks []Task
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, fmt.Errorf("source: scan task page: %w", err)
		}
		tasks = append(tasks, *task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("source: read task page: %w", err)
	}
	return tasks, nil
}

// TasksForSnapshot reads every task of the given projects matching a snapshot
// filter. An empty project list matches nothing: the caller passes the
// allowlist of the consumer. An empty status list means "any status".
func (r *Reader) TasksForSnapshot(ctx context.Context, q Querier,
	projects []string, statuses []string) ([]Task, error) {
	rows, err := q.Query(ctx,
		"SELECT id, project_id, title, status, revision, updated_at, current_run_id, base_commit, review_policy, content_revision "+
			"FROM "+r.View("observer_task_metadata")+
			" WHERE project_id = ANY($1::uuid[])"+
			"   AND (cardinality($2::text[]) = 0 OR status = ANY($2))"+
			" ORDER BY updated_at, id",
		projects, statuses)
	if err != nil {
		return nil, fmt.Errorf("source: read snapshot tasks: %w", err)
	}
	defer rows.Close()

	var tasks []Task
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, fmt.Errorf("source: scan snapshot task: %w", err)
		}
		tasks = append(tasks, *task)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("source: read snapshot tasks: %w", err)
	}
	return tasks, nil
}

// ReadCursor loads observer_state.read_cursor. The boolean result reports
// whether a cursor is stored; a nil cursor (loss of the cursor, EVT-013)
// means snapshot reconciliation is required.
//
// The value is stored as a plain bigint (observer migration 00001). The
// "src1_..." opaque form of OBSERVER_IMPLEMENTATION_NOTES §5 applies only if
// the cursor is ever exposed outside the observer; internally it stays a
// bigint and is never encoded.
func (r *Reader) ReadCursor(ctx context.Context, q Querier, lock bool) (int64, bool, error) {
	statement := "SELECT read_cursor FROM observer.observer_state WHERE id = 1"
	if lock {
		statement += " FOR UPDATE"
	}

	var cursor sql.NullInt64
	err := q.QueryRow(ctx, statement).Scan(&cursor)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, fmt.Errorf("source: read the durable cursor: %w", err)
	}
	if !cursor.Valid {
		return 0, false, nil
	}
	return cursor.Int64, true, nil
}

// SaveReadCursor stores the durable read cursor as a singleton row.
func (r *Reader) SaveReadCursor(ctx context.Context, q Querier, cursor int64) error {
	if _, err := q.Exec(ctx,
		"INSERT INTO observer.observer_state (id, read_cursor, updated_at) VALUES (1, $1, now())"+
			" ON CONFLICT (id) DO UPDATE SET read_cursor = EXCLUDED.read_cursor, updated_at = now()",
		cursor); err != nil {
		return fmt.Errorf("source: save the durable cursor: %w", err)
	}
	return nil
}

// EnsureStateRow creates the singleton observer_state row when absent.
func (r *Reader) EnsureStateRow(ctx context.Context, q Querier) error {
	if _, err := q.Exec(ctx,
		"INSERT INTO observer.observer_state (id) VALUES (1) ON CONFLICT (id) DO NOTHING"); err != nil {
		return fmt.Errorf("source: ensure the state row: %w", err)
	}
	return nil
}

// ErrNotFound reports a missing view row.
var ErrNotFound = errors.New("source: not found")

func scanTask(row pgx.Row) (*Task, error) {
	var task Task
	var id, projectID, currentRunID pgtype.UUID
	var baseCommit *string
	if err := row.Scan(&id, &projectID, &task.Title, &task.Status, &task.Revision,
		&task.UpdatedAt, &currentRunID, &baseCommit, &task.ReviewPolicy, &task.ContentRevision); err != nil {
		return nil, err
	}
	task.ID = uuidValue(id)
	task.ProjectID = uuidValue(projectID)
	task.BaseCommit = baseCommit
	if currentRunID.Valid {
		runID := uuidValue(currentRunID)
		task.CurrentRunID = &runID
	}
	return &task, nil
}

func scanRun(row pgx.Row) (*Run, error) {
	var run Run
	var id, taskID pgtype.UUID
	var finishedAt *time.Time
	if err := row.Scan(&id, &taskID, &run.RunTaskRevision, &run.Attempt,
		&run.Status, &run.StartedAt, &finishedAt, &run.ContentRevision); err != nil {
		return nil, err
	}
	run.ID = uuidValue(id)
	run.TaskID = uuidValue(taskID)
	run.FinishedAt = finishedAt
	return &run, nil
}

func scanAuditRecord(row pgx.Row) (*AuditRecord, error) {
	var record AuditRecord
	var taskID, runID pgtype.UUID
	if err := row.Scan(&record.SourceCursor, &taskID, &runID, &record.Type,
		&record.ResultingStatus, &record.CreatedAt); err != nil {
		return nil, err
	}
	if taskID.Valid {
		id := uuidValue(taskID)
		record.TaskID = &id
	}
	if runID.Valid {
		id := uuidValue(runID)
		record.RunID = &id
	}
	return &record, nil
}

func uuidValue(value pgtype.UUID) uuid.UUID {
	return uuid.UUID(value.Bytes)
}
