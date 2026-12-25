// Package reconcile polls the TaskMesh audit stream and materializes observer
// events.
//
// One batch is one transaction: events, deliveries, supersede, the delivery
// mutation journal and observer_state.read_cursor commit together (EVT-012).
// A loop processes a bounded batch at a time and continues after each commit,
// so there is no unbounded transaction.
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgtype"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/observer/events"
	"github.com/taskmesh/taskmesh/internal/observer/source"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
)

// DefaultBatchSize bounds the number of audit records and tasks processed in
// one transaction.
const DefaultBatchSize = 100

// Supersede reason for a live-state mismatch (STORE-018).
const ReasonStateChanged = "state_changed"

// Options configures the polling engine. Interval and scheduling live outside
// this package: the engine exposes bounded steps that the caller drives.
type Options struct {
	// Schema is the schema holding the TaskMesh observer views.
	Schema string
	// BatchSize bounds one transaction. Non-positive means the default.
	BatchSize int
	// Now is the clock. Nil means time.Now.
	Now func() time.Time
	// Logger receives warnings about states that are skipped instead of
	// aborting a batch. Nil means slog.Default().
	Logger *slog.Logger
}

// Result summarizes processed work.
type Result struct {
	Batches    int
	Records    int
	Tasks      int
	Events     int
	Deliveries int
	Superseded int
	Cursor     int64
	Recovered  bool
}

// Engine polls the audit stream and runs snapshot reconciliation.
type Engine struct {
	pool   *pgxpool.Pool
	reader *source.Reader
	writer *obspostgres.Writer
	batch  int
	now    func() time.Time
	logger *slog.Logger
}

// New creates a polling engine over one observer pool (OBS-012e).
func New(pool *pgxpool.Pool, opts Options) *Engine {
	batch := opts.BatchSize
	if batch <= 0 {
		batch = DefaultBatchSize
	}
	now := opts.Now
	if now == nil {
		now = time.Now
	}
	logger := opts.Logger
	if logger == nil {
		logger = slog.Default()
	}
	return &Engine{
		pool:   pool,
		reader: source.NewReader(opts.Schema),
		writer: obspostgres.NewWriter(pool),
		batch:  batch,
		now:    now,
		logger: logger,
	}
}

// Poll processes the audit stream until no full batch remains. When the
// durable read cursor is lost (EVT-013) it first runs snapshot reconciliation
// and restores the cursor to the audit high-water mark.
func (e *Engine) Poll(ctx context.Context) (Result, error) {
	var total Result

	_, ok, err := e.reader.ReadCursor(ctx, e.pool, false)
	if err != nil {
		return total, err
	}
	if !ok {
		recovered, err := e.Recover(ctx)
		merge(&total, recovered)
		if err != nil {
			return total, err
		}
	}

	for {
		batch, hasRecords, err := e.PollBatch(ctx)
		merge(&total, batch)
		if err != nil {
			return total, err
		}
		if !hasRecords {
			return total, nil
		}
	}
}

// PollBatch processes at most one audit batch in one transaction. The boolean
// result reports whether the batch was full and more records may follow.
func (e *Engine) PollBatch(ctx context.Context) (Result, bool, error) {
	var result Result

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return result, false, fmt.Errorf("reconcile: begin poll batch: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := e.reader.EnsureStateRow(ctx, tx); err != nil {
		return result, false, err
	}
	cursor, ok, err := e.reader.ReadCursor(ctx, tx, true)
	if err != nil {
		return result, false, err
	}
	if !ok {
		// Another writer removed the cursor between the check and the lock;
		// reconciliation will restore it on the next Poll.
		return result, false, nil
	}

	records, err := e.reader.AuditAfter(ctx, tx, cursor, e.batch)
	if err != nil {
		return result, false, err
	}
	result.Records = len(records)
	result.Cursor = cursor
	if len(records) == 0 {
		if err := tx.Commit(ctx); err != nil {
			return result, false, fmt.Errorf("reconcile: commit empty poll batch: %w", err)
		}
		return result, false, nil
	}

	taskIDs := distinctTasks(records)
	registry := newTaskRegistry()

	for _, taskID := range taskIDs {
		// STORE-018: supersede the stale events of this task before any new
		// delivery is created, in the same transaction. A consumer never sees
		// the old and the new actionable event at the same time.
		superseded, err := e.supersedeTask(ctx, tx, registry, taskID)
		if err != nil {
			return result, false, err
		}
		result.Superseded += superseded

		task, err := registry.task(ctx, e.reader, tx, taskID)
		if err != nil {
			if errors.Is(err, source.ErrNotFound) {
				continue
			}
			return result, false, err
		}
		if _, ok := events.TypeForStatus(task.Status); !ok {
			continue
		}
		if !statusMatchesBatch(records, task.ID, task.Status) {
			// Live status changed after the audit record; wait for a
			// consistent record (EVT-011). The gate is per task: a matching
			// record of another task in the batch proves nothing.
			continue
		}

		cursorText := events.SnapshotSourceCursor(task.ID, task.UpdatedAt)
		if record := matchingRecord(records, task.ID, task.Status); record != nil {
			cursorText = events.AuditSourceCursor(record.SourceCursor)
		}
		created, err := e.materialize(ctx, tx, task, cursorText)
		if err != nil {
			if errors.Is(err, events.ErrInvalidState) {
				e.logger.Warn("observer: skip a task state with no canonical event",
					slog.String("task_id", task.ID.String()),
					slog.Any("error", err))
				continue
			}
			return result, false, err
		}
		result.Tasks++
		result.Events += created.Events
		result.Deliveries += created.Deliveries
	}

	lastCursor := records[len(records)-1].SourceCursor
	if err := e.reader.SaveReadCursor(ctx, tx, lastCursor); err != nil {
		return result, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return result, false, fmt.Errorf("reconcile: commit poll batch: %w", err)
	}

	result.Batches = 1
	result.Cursor = lastCursor
	return result, len(records) == e.batch, nil
}

// Reconcile materializes the current actionable TaskMesh state and supersedes
// stale events. It never advances observer_state.read_cursor.
func (e *Engine) Reconcile(ctx context.Context) (Result, error) {
	var total Result

	pages, err := e.reconcileTasks(ctx)
	merge(&total, pages)
	if err != nil {
		return total, err
	}
	supersededTotal, err := e.supersedeAll(ctx)
	total.Superseded += supersededTotal
	if err != nil {
		return total, err
	}
	return total, nil
}

// Recover runs reconciliation and restores a lost read cursor to the audit
// high-water mark. The high-water mark is read before materialization, so an
// audit record written during recovery is still processed by the next poll.
func (e *Engine) Recover(ctx context.Context) (Result, error) {
	maxCursor, err := e.reader.AuditMax(ctx, e.pool)
	if err != nil {
		return Result{}, err
	}

	result, err := e.Reconcile(ctx)
	result.Recovered = true
	if err != nil {
		return result, err
	}

	tx, err := e.pool.Begin(ctx)
	if err != nil {
		return result, fmt.Errorf("reconcile: begin cursor recovery: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := e.reader.EnsureStateRow(ctx, tx); err != nil {
		return result, err
	}
	if err := e.reader.SaveReadCursor(ctx, tx, maxCursor); err != nil {
		return result, err
	}
	if err := tx.Commit(ctx); err != nil {
		return result, fmt.Errorf("reconcile: commit cursor recovery: %w", err)
	}
	result.Cursor = maxCursor
	return result, nil
}

// reconcileTasks materializes one bounded page per transaction.
func (e *Engine) reconcileTasks(ctx context.Context) (Result, error) {
	var total Result

	afterUpdatedAt := time.Time{}
	afterID := uuid.Nil
	for {
		tx, err := e.pool.Begin(ctx)
		if err != nil {
			return total, fmt.Errorf("reconcile: begin snapshot page: %w", err)
		}

		tasks, pageErr := e.reader.TasksPage(ctx, tx, source.ReconcileStatuses,
			afterUpdatedAt, afterID, e.batch)
		if pageErr != nil {
			_ = tx.Rollback(ctx)
			return total, pageErr
		}
		if len(tasks) == 0 {
			if err := tx.Commit(ctx); err != nil {
				return total, fmt.Errorf("reconcile: commit empty snapshot page: %w", err)
			}
			return total, nil
		}

		registry := newTaskRegistry()
		for i := range tasks {
			task := &tasks[i]
			// The same rule as in a poll batch: the live check and the
			// supersede of stale events run before the new event and its
			// deliveries, in this page's transaction (STORE-018).
			superseded, err := e.supersedeTask(ctx, tx, registry, task.ID)
			if err != nil {
				_ = tx.Rollback(ctx)
				return total, err
			}
			total.Superseded += superseded

			cursorText := events.SnapshotSourceCursor(task.ID, task.UpdatedAt)
			created, err := e.materialize(ctx, tx, task, cursorText)
			if err != nil {
				if errors.Is(err, events.ErrInvalidState) {
					e.logger.Warn("observer: skip a task state with no canonical event",
						slog.String("task_id", task.ID.String()),
						slog.Any("error", err))
					continue
				}
				_ = tx.Rollback(ctx)
				return total, err
			}
			total.Tasks++
			total.Events += created.Events
			total.Deliveries += created.Deliveries
		}

		last := tasks[len(tasks)-1]
		afterUpdatedAt, afterID = last.UpdatedAt, last.ID
		if err := tx.Commit(ctx); err != nil {
			return total, fmt.Errorf("reconcile: commit snapshot page: %w", err)
		}
		total.Batches++

		if len(tasks) < e.batch {
			return total, nil
		}
	}
}

// supersedeAll walks every not-yet-superseded event in bounded pages.
func (e *Engine) supersedeAll(ctx context.Context) (int, error) {
	superseded := 0
	afterCursor := int64(0)
	for {
		tx, err := e.pool.Begin(ctx)
		if err != nil {
			return superseded, fmt.Errorf("reconcile: begin supersede page: %w", err)
		}

		eventIDs, err := e.unsupersededEvents(ctx, tx, afterCursor, e.batch)
		if err != nil {
			_ = tx.Rollback(ctx)
			return superseded, err
		}
		if len(eventIDs) == 0 {
			if err := tx.Commit(ctx); err != nil {
				return superseded, fmt.Errorf("reconcile: commit empty supersede page: %w", err)
			}
			return superseded, nil
		}

		registry := newTaskRegistry()
		for _, stored := range eventIDs {
			stale, err := e.eventIsStale(ctx, tx, registry, &stored)
			if err != nil {
				_ = tx.Rollback(ctx)
				return superseded, err
			}
			if !stale {
				continue
			}
			changed, _, err := e.writer.SupersedeEvent(ctx, tx, stored.EventID, ReasonStateChanged, e.now())
			if err != nil {
				_ = tx.Rollback(ctx)
				return superseded, err
			}
			if changed {
				superseded++
			}
		}

		afterCursor = eventIDs[len(eventIDs)-1].EventCursor
		if err := tx.Commit(ctx); err != nil {
			return superseded, fmt.Errorf("reconcile: commit supersede page: %w", err)
		}
		if len(eventIDs) < e.batch {
			return superseded, nil
		}
	}
}

// materialize builds and writes one event for the live task state.
func (e *Engine) materialize(ctx context.Context, tx pgx.Tx,
	task *source.Task, cursorText string) (Result, error) {
	var result Result

	normalized, ok, err := e.buildEvent(ctx, tx, task, cursorText)
	if err != nil {
		return result, err
	}
	if !ok {
		return result, nil
	}

	inserted, err := e.writer.InsertEvent(ctx, tx, normalized)
	if err != nil {
		return result, err
	}
	if !inserted {
		return result, nil
	}
	result.Events = 1

	deliveries, err := e.writer.CreateDeliveries(ctx, tx,
		normalized.EventID, normalized.ProjectID, normalized.EventType, e.now())
	if err != nil {
		return result, err
	}
	result.Deliveries = deliveries
	return result, nil
}

// buildEvent assembles the normalized event of the live task state, applying
// the provenance rules of EVT-001a/EVT-001b.
func (e *Engine) buildEvent(ctx context.Context, tx pgx.Tx,
	task *source.Task, cursorText string) (*events.Event, bool, error) {
	project, err := e.reader.Project(ctx, tx, task.ProjectID)
	if err != nil {
		if !errors.Is(err, source.ErrNotFound) {
			return nil, false, err
		}
		// The event still carries the project_id of the task; an unknown
		// project name stays empty (ROUTE-005: unrouted, no delivery).
		project = &source.Project{ID: task.ProjectID}
	}

	input := events.Input{
		Task:         *task,
		Project:      *project,
		SourceCursor: cursorText,
		Now:          e.now(),
	}

	// review_policy takes no part here: EVT-006 binds review_ready to the live
	// task.status = review and to a canonical reviewed run only. The policy is
	// a TaskMesh review setting, not an observer gate, so snapshots do not
	// filter by status either.
	if task.Status == events.StatusDone {
		// EVT-002/EVT-008: done is disabled by default and is created only
		// when an enabled subscription of the project explicitly lists it.
		// The subscription set is read on every poll (R6), so a change applies
		// to the next processed state, never retroactively.
		subscribed, err := e.doneSubscribed(ctx, tx, task.ProjectID)
		if err != nil {
			return nil, false, err
		}
		if !subscribed {
			return nil, false, nil
		}
	}

	switch task.Status {
	case events.StatusReview:
		runs, err := e.reader.SucceededRuns(ctx, tx, task.ID)
		if err != nil {
			return nil, false, err
		}
		reviewed := events.CanonicalReviewedRun(runs)
		if reviewed == nil {
			// EVT-006: no canonical reviewed run, no review_ready.
			return nil, false, nil
		}
		git, err := e.reader.GitResult(ctx, tx, reviewed.ID)
		if err != nil {
			return nil, false, err
		}
		input.Run = reviewed
		input.Git = git
	default:
		provenance, err := e.reader.Provenance(ctx, tx, task.ID, task.Status)
		if err != nil {
			return nil, false, err
		}
		if provenance != nil && provenance.RunID != nil {
			run, err := e.reader.Run(ctx, tx, *provenance.RunID)
			if err != nil {
				if !errors.Is(err, source.ErrNotFound) {
					return nil, false, err
				}
			} else {
				git, err := e.reader.GitResult(ctx, tx, run.ID)
				if err != nil {
					return nil, false, err
				}
				input.Run = run
				input.Git = git
			}
		}
	}

	normalized, ok, err := events.Normalize(input)
	if err != nil {
		return nil, false, err
	}
	return normalized, ok, nil
}

// doneSubscribed reports whether an enabled subscription of the project
// explicitly includes done (EVT-002, EVT-008). A disabled consumer does not
// count: its subscriptions cannot enable the event.
func (e *Engine) doneSubscribed(ctx context.Context, tx pgx.Tx, projectID uuid.UUID) (bool, error) {
	var subscribed bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (
		    SELECT 1
		    FROM observer.observer_subscriptions AS s
		    JOIN observer.observer_consumers AS c ON c.consumer_id = s.consumer_id
		    WHERE s.project_id = $1
		      AND s.enabled
		      AND c.enabled
		      AND c.revoked_at IS NULL
		      AND 'done' = ANY(s.event_types))`, projectID).Scan(&subscribed); err != nil {
		return false, fmt.Errorf("reconcile: read done subscriptions of project %s: %w", projectID, err)
	}
	return subscribed, nil
}

// supersedeTask runs the STORE-018 live check for every unsuperseded event of
// one task. It is called before the new event of the task is materialized, so
// no delivery of a stale event is issued next to the new one.
func (e *Engine) supersedeTask(ctx context.Context, tx pgx.Tx,
	registry *taskRegistry, taskID uuid.UUID) (int, error) {
	rows, err := tx.Query(ctx,
		`SELECT ev.event_cursor, ev.event_id, ev.task_id, ev.event_type, ev.status,
		        ev.run_id, ev.run_task_revision, ev.head_commit, ev.base_commit, ev.result_ref
		 FROM observer.observer_events AS ev
		 WHERE ev.task_id = $1 AND ev.superseded_at IS NULL
		 ORDER BY ev.event_cursor`, taskID)
	if err != nil {
		return 0, fmt.Errorf("reconcile: read events of task %s: %w", taskID, err)
	}
	var stored []storedEvent
	for rows.Next() {
		event, err := scanStoredEvent(rows)
		if err != nil {
			rows.Close()
			return 0, err
		}
		stored = append(stored, *event)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("reconcile: read events of task %s: %w", taskID, err)
	}
	rows.Close()

	superseded := 0
	for i := range stored {
		stale, err := e.eventIsStale(ctx, tx, registry, &stored[i])
		if err != nil {
			return superseded, err
		}
		if !stale {
			continue
		}
		changed, _, err := e.writer.SupersedeEvent(ctx, tx, stored[i].EventID, ReasonStateChanged, e.now())
		if err != nil {
			return superseded, err
		}
		if changed {
			superseded++
		}
	}
	return superseded, nil
}

// eventIsStale applies the STORE-018 live check.
func (e *Engine) eventIsStale(ctx context.Context, tx pgx.Tx,
	registry *taskRegistry, stored *storedEvent) (bool, error) {
	task, err := registry.task(ctx, e.reader, tx, stored.TaskID)
	if err != nil {
		if errors.Is(err, source.ErrNotFound) {
			return true, nil
		}
		return false, err
	}
	if task.Status != stored.Status {
		return true, nil
	}

	if stored.EventType == events.TypeReviewReady {
		runs, err := e.reader.SucceededRuns(ctx, tx, task.ID)
		if err != nil {
			return false, err
		}
		reviewed := events.CanonicalReviewedRun(runs)
		if reviewed == nil || stored.RunID == nil || *stored.RunID != reviewed.ID {
			return true, nil
		}
		if stored.RunTaskRevision == nil || *stored.RunTaskRevision != reviewed.RunTaskRevision {
			return true, nil
		}
		git, err := e.reader.GitResult(ctx, tx, reviewed.ID)
		if err != nil {
			return false, err
		}
		if !gitMatchesEvent(git, stored) {
			return true, nil
		}
		return false, nil
	}

	provenance, err := e.reader.Provenance(ctx, tx, task.ID, stored.Status)
	if err != nil {
		return false, err
	}
	var provenanceRun *uuid.UUID
	if provenance != nil {
		provenanceRun = provenance.RunID
	}
	if !sameUUID(provenanceRun, stored.RunID) {
		return true, nil
	}
	if provenanceRun == nil {
		return stored.BaseCommit != nil || stored.HeadCommit != nil || stored.ResultRef != nil, nil
	}

	run, err := e.reader.Run(ctx, tx, *provenanceRun)
	if err != nil {
		if errors.Is(err, source.ErrNotFound) {
			return true, nil
		}
		return false, err
	}
	if stored.RunTaskRevision == nil || *stored.RunTaskRevision != run.RunTaskRevision {
		return true, nil
	}
	git, err := e.reader.GitResult(ctx, tx, run.ID)
	if err != nil {
		return false, err
	}
	return !gitMatchesEvent(git, stored), nil
}

func gitMatchesEvent(git *source.GitResult, stored *storedEvent) bool {
	if git == nil {
		return stringValue(stored.BaseCommit) == "" &&
			stringValue(stored.HeadCommit) == "" &&
			stringValue(stored.ResultRef) == ""
	}
	return stringValue(stored.BaseCommit) == git.BaseCommit &&
		stringValue(stored.HeadCommit) == git.HeadCommit &&
		stringValue(stored.ResultRef) == git.ResultRef
}

type storedEvent struct {
	EventCursor     int64
	EventID         uuid.UUID
	TaskID          uuid.UUID
	EventType       string
	Status          string
	RunID           *uuid.UUID
	RunTaskRevision *int64
	HeadCommit      *string
	BaseCommit      *string
	ResultRef       *string
}

func scanStoredEvent(row pgx.Row) (*storedEvent, error) {
	var stored storedEvent
	var eventID, taskID pgtype.UUID
	var runID pgtype.UUID
	if err := row.Scan(&stored.EventCursor, &eventID, &taskID, &stored.EventType,
		&stored.Status, &runID, &stored.RunTaskRevision, &stored.HeadCommit,
		&stored.BaseCommit, &stored.ResultRef); err != nil {
		return nil, fmt.Errorf("reconcile: scan event: %w", err)
	}
	stored.EventID = uuid.UUID(eventID.Bytes)
	stored.TaskID = uuid.UUID(taskID.Bytes)
	if runID.Valid {
		value := uuid.UUID(runID.Bytes)
		stored.RunID = &value
	}
	return &stored, nil
}

func (e *Engine) unsupersededEvents(ctx context.Context, tx pgx.Tx,
	afterCursor int64, limit int) ([]storedEvent, error) {
	rows, err := tx.Query(ctx,
		`SELECT event_cursor, event_id, task_id, event_type, status,
		        run_id, run_task_revision, head_commit, base_commit, result_ref
		 FROM observer.observer_events
		 WHERE superseded_at IS NULL AND event_cursor > $1
		 ORDER BY event_cursor LIMIT $2`, afterCursor, limit)
	if err != nil {
		return nil, fmt.Errorf("reconcile: read unsuperseded events: %w", err)
	}
	defer rows.Close()

	var stored []storedEvent
	for rows.Next() {
		event, err := scanStoredEvent(rows)
		if err != nil {
			return nil, err
		}
		stored = append(stored, *event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("reconcile: read unsuperseded events: %w", err)
	}
	return stored, nil
}

// taskRegistry caches task reads inside one transaction.
type taskRegistry struct {
	tasks map[uuid.UUID]*source.Task
}

func newTaskRegistry() *taskRegistry {
	return &taskRegistry{tasks: make(map[uuid.UUID]*source.Task)}
}

func (r *taskRegistry) task(ctx context.Context, reader *source.Reader,
	q source.Querier, taskID uuid.UUID) (*source.Task, error) {
	if task, ok := r.tasks[taskID]; ok {
		return task, nil
	}
	task, err := reader.Task(ctx, q, taskID)
	if err != nil {
		return nil, err
	}
	r.tasks[taskID] = task
	return task, nil
}

func distinctTasks(records []source.AuditRecord) []uuid.UUID {
	seen := make(map[uuid.UUID]struct{}, len(records))
	ordered := make([]uuid.UUID, 0, len(records))
	for _, record := range records {
		if record.TaskID == nil {
			continue
		}
		if _, ok := seen[*record.TaskID]; ok {
			continue
		}
		seen[*record.TaskID] = struct{}{}
		ordered = append(ordered, *record.TaskID)
	}
	return ordered
}

func statusMatchesBatch(records []source.AuditRecord, taskID uuid.UUID, status string) bool {
	return matchingRecord(records, taskID, status) != nil
}

// matchingRecord returns the latest (source_cursor DESC) provenance record of
// one task (EVT-001b): a status-producing record whose resulting_status equals
// status. Records of other tasks in the same batch never provide provenance.
func matchingRecord(records []source.AuditRecord, taskID uuid.UUID, status string) *source.AuditRecord {
	var matched *source.AuditRecord
	for i := range records {
		record := &records[i]
		if record.TaskID == nil || *record.TaskID != taskID {
			continue
		}
		if record.ResultingStatus == nil || *record.ResultingStatus != status {
			continue
		}
		if !isProvenanceType(record.Type) {
			continue
		}
		if matched == nil || record.SourceCursor > matched.SourceCursor {
			matched = record
		}
	}
	return matched
}

func isProvenanceType(eventType string) bool {
	for _, allowed := range source.ProvenanceEventTypes {
		if eventType == allowed {
			return true
		}
	}
	return false
}

func sameUUID(a, b *uuid.UUID) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

func stringValue(value *string) string {
	if value == nil {
		return ""
	}
	return *value
}

func merge(total *Result, incoming Result) {
	total.Batches += incoming.Batches
	total.Records += incoming.Records
	total.Tasks += incoming.Tasks
	total.Events += incoming.Events
	total.Deliveries += incoming.Deliveries
	total.Superseded += incoming.Superseded
	if incoming.Cursor != 0 {
		total.Cursor = incoming.Cursor
	}
	if incoming.Recovered {
		total.Recovered = true
	}
}
