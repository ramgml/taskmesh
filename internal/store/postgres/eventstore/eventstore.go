// Package eventstore implements the task event persistence on PostgreSQL.
//
// The event stream is append only. The cursor is assigned by PostgreSQL, so
// the order of the events never depends on a client clock (SPEC §25).
package eventstore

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

// Event is a single entry of the task event stream.
type Event struct {
	// Cursor is the monotonic position of the event.
	Cursor postgres.EventCursor `json:"cursor"`
	// TaskID is the task the event belongs to.
	TaskID *domain.TaskID `json:"task_id,omitempty"`
	// RunID is the run the event belongs to.
	RunID *domain.RunID `json:"run_id,omitempty"`
	// AgentID is the identity that produced the event.
	AgentID *domain.AgentID `json:"agent_id,omitempty"`
	// Type is the event type.
	Type string `json:"type"`
	// ClientEventID makes the event idempotent. A second event with the
	// same identifier of the same run is rejected.
	ClientEventID *string `json:"client_event_id,omitempty"`
	// Data is the structured payload of the event.
	Data map[string]any `json:"data,omitempty"`
	// CreatedAt is the database timestamp of the event.
	CreatedAt time.Time `json:"created_at"`
}

// Event types used by TaskMesh.
const (
	TypeTaskCreated   = "task.created"
	TypeTaskUpdated   = "task.updated"
	TypeTaskClaimed   = "task.claimed"
	TypeTaskTakeover  = "task.takeover"
	TypeTaskCompleted = "task.completed"
	TypeTaskFailed    = "task.failed"
	TypeTaskBlocked   = "task.blocked"
	TypeTaskReleased  = "task.released"
	TypeTaskCancelled = "task.cancelled"
	TypeTaskResolved  = "task.resolved"
	TypeTaskRequeued  = "task.requeued"
	TypeTaskReviewed  = "task.reviewed"
	TypeTaskCommented = "task.commented"
	TypeRunProgress   = "run.progress"
)

// ErrDuplicateClientEvent is returned when an event with the same client
// event id already exists for the run.
var ErrDuplicateClientEvent = errors.New("eventstore: duplicate client event id")

// isUniqueViolation reports whether the error is a unique constraint
// violation.
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		return pgErr.Code == "23505"
	}
	return false
}

// Repository is the event persistence.
type Repository struct {
	pool *pgxpool.Pool
}

// NewRepository creates an event repository on the given pool.
func NewRepository(pool *pgxpool.Pool) *Repository {
	return &Repository{pool: pool}
}

// Append stores an event and returns it with the assigned cursor.
//
// The event and the cursor are written in the same transaction as the
// domain mutation, so an audit event can never be lost.
func (r *Repository) Append(ctx context.Context, tx pgx.Tx, event Event) (Event, error) {
	data, err := json.Marshal(orEmptyMap(event.Data))
	if err != nil {
		return Event{}, fmt.Errorf("eventstore: encode event data: %w", err)
	}

	// The insert runs inside a savepoint: a duplicate client event id
	// aborts the statement, and an aborted statement would abort the
	// whole transaction of the caller.
	nested, err := tx.Begin(ctx)
	if err != nil {
		return Event{}, fmt.Errorf("eventstore: begin savepoint: %w", err)
	}

	var stored Event
	err = nested.QueryRow(ctx,
		`INSERT INTO task_events (task_id, run_id, agent_id, type, data, client_event_id)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 RETURNING cursor, task_id, run_id, agent_id, type, data, created_at`,
		event.TaskID, event.RunID, event.AgentID, event.Type, data, event.ClientEventID).
		Scan(&stored.Cursor, &stored.TaskID, &stored.RunID, &stored.AgentID,
			&stored.Type, &data, &stored.CreatedAt)
	if err != nil {
		_ = nested.Rollback(ctx)
		if isUniqueViolation(err) {
			return Event{}, ErrDuplicateClientEvent
		}
		return Event{}, fmt.Errorf("eventstore: append event: %w", err)
	}
	if err := nested.Commit(ctx); err != nil {
		return Event{}, fmt.Errorf("eventstore: release savepoint: %w", err)
	}
	if err := json.Unmarshal(data, &stored.Data); err != nil {
		return Event{}, fmt.Errorf("eventstore: decode event data: %w", err)
	}
	return stored, nil
}

// Filter selects the events returned by List.
type Filter struct {
	// ProjectID restricts the result to events of tasks of one project.
	// When set, events without a task are excluded: they belong to no
	// project (project isolation by default).
	ProjectID *domain.ProjectID
	// TaskID restricts the result to the events of a task.
	TaskID *domain.TaskID
	// RunID restricts the result to the events of a run.
	RunID *domain.RunID
	// Types restricts the result to the given event types.
	Types []string
	// After returns only the events with a cursor greater than the given
	// one.
	After postgres.EventCursor
	// Limit bounds the number of returned rows.
	Limit int
}

// DefaultLimit is the page size used when the caller does not set one.
const DefaultLimit = 100

// MaxLimit is the largest page size a caller may request.
const MaxLimit = 500

// List returns the events after the given cursor.
//
// The events are ordered by their cursor, so a client that follows the
// stream never sees an event twice and never skips one.
func (r *Repository) List(ctx context.Context, filter Filter) ([]Event, error) {
	limit := filter.Limit
	if limit <= 0 {
		limit = DefaultLimit
	}
	if limit > MaxLimit {
		limit = MaxLimit
	}

	args := []any{}
	where := []string{"cursor > $1"}
	args = append(args, int64(filter.After))

	add := func(clause string, value any) {
		args = append(args, value)
		where = append(where, fmt.Sprintf(clause, len(args)))
	}

	if filter.TaskID != nil {
		add("task_events.task_id = $%d", *filter.TaskID)
	}
	if filter.RunID != nil {
		add("task_events.run_id = $%d", *filter.RunID)
	}
	if len(filter.Types) > 0 {
		add("task_events.type = ANY($%d::text[])", filter.Types)
	}
	from := "FROM task_events"
	if filter.ProjectID != nil {
		add("tasks.project_id = $%d", *filter.ProjectID)
		from = "FROM task_events JOIN tasks ON tasks.id = task_events.task_id"
	}

	query := `SELECT task_events.cursor, task_events.task_id, task_events.run_id,
		task_events.agent_id, task_events.type, task_events.data, task_events.created_at
		` + from + ` WHERE ` + joinClauses(where, " AND ") +
		` ORDER BY task_events.cursor ASC LIMIT $` + fmt.Sprint(len(args)+1)
	args = append(args, limit)

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("eventstore: list events: %w", err)
	}
	defer rows.Close()

	events := make([]Event, 0, limit)
	for rows.Next() {
		var (
			event Event
			data  []byte
		)
		if err := rows.Scan(&event.Cursor, &event.TaskID, &event.RunID, &event.AgentID,
			&event.Type, &data, &event.CreatedAt); err != nil {
			return nil, fmt.Errorf("eventstore: scan event: %w", err)
		}
		if err := json.Unmarshal(data, &event.Data); err != nil {
			return nil, fmt.Errorf("eventstore: decode event data: %w", err)
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("eventstore: iterate events: %w", err)
	}
	return events, nil
}

// LastCursor returns the cursor of the newest event, or zero when the
// stream is empty.
func (r *Repository) LastCursor(ctx context.Context) (postgres.EventCursor, error) {
	var cursor postgres.EventCursor
	err := r.pool.QueryRow(ctx, `SELECT COALESCE(MAX(cursor), 0) FROM task_events`).Scan(&cursor)
	if err != nil {
		return 0, fmt.Errorf("eventstore: last cursor: %w", err)
	}
	return cursor, nil
}

func orEmptyMap(values map[string]any) map[string]any {
	if values == nil {
		return map[string]any{}
	}
	return values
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
