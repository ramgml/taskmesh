package tasks

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
)

// Propagator applies the terminal outcome of a task to its dependents.
//
// The propagation is transaction scoped: the caller passes the transaction
// that performed the terminal transition, and every status change and audit
// event is written in that transaction. The propagator never creates runs
// (SPEC §12 DEP-003, DEP-004).
type Propagator struct {
	tasks  *taskstore.Repository
	events *eventstore.Repository
}

// NewPropagator creates a dependency propagator.
func NewPropagator(pool *pgxpool.Pool) *Propagator {
	return &Propagator{
		tasks:  taskstore.NewRepository(pool),
		events: eventstore.NewRepository(pool),
	}
}

// Propagate applies the terminal outcome of a task to its dependents.
//
//   - done moves the eligible descendants from pending to ready;
//   - failed and cancelled block the descendants recursively;
//   - an explicit operator hold (blocked) is preserved until an explicit
//     resolve, even when the dependencies become viable again.
func (p *Propagator) Propagate(ctx context.Context, tx pgx.Tx,
	taskID domain.TaskID, outcome domain.TaskStatus) error {

	switch outcome {
	case domain.TaskStatusDone, domain.TaskStatusFailed, domain.TaskStatusCancelled:
	default:
		return domain.NewError(domain.CodeInvalidRequest,
			"outcome %q is not a terminal dependency outcome", outcome)
	}

	visited := map[domain.TaskID]bool{taskID: true}
	return p.propagate(ctx, tx, taskID, outcome, visited)
}

// propagate walks the dependent graph breadth first.
func (p *Propagator) propagate(ctx context.Context, tx pgx.Tx,
	source domain.TaskID, outcome domain.TaskStatus, visited map[domain.TaskID]bool) error {

	dependents, err := p.tasks.DependentsTx(ctx, tx, source)
	if err != nil {
		return err
	}

	for _, dependent := range dependents {
		if visited[dependent] {
			continue
		}
		visited[dependent] = true

		task, err := p.tasks.Lock(ctx, tx, dependent)
		if err != nil {
			return err
		}

		status, changed, err := p.nextStatus(ctx, tx, task, outcome)
		if err != nil {
			return err
		}

		if changed {
			updated := task
			updated.Status = status
			updated, err = p.tasks.Update(ctx, tx, task.ID, task.Revision, updated, taskstore.LifecycleOnly)
			if err != nil {
				return err
			}

			eventType := eventstore.TypeTaskResolved
			if status == domain.TaskStatusBlocked {
				eventType = eventstore.TypeTaskBlocked
			}
			if _, err := p.events.Append(ctx, tx, eventstore.Event{
				TaskID: &updated.ID,
				Type:   eventType,
				Data: map[string]any{
					"revision":         updated.Revision,
					"content_revision": updated.ContentRevision,
					"status":           string(updated.Status),
					"reason":           "dependency_" + string(outcome),
					"source":           string(source),
				},
			}); err != nil {
				return err
			}
		}

		// The descendants of a blocked dependent are blocked as well.
		if err := p.propagate(ctx, tx, dependent, outcome, visited); err != nil {
			return err
		}
	}

	return nil
}

// nextStatus computes the status of a dependent after the outcome of its
// dependency.
func (p *Propagator) nextStatus(ctx context.Context, tx pgx.Tx, task domain.Task,
	outcome domain.TaskStatus) (domain.TaskStatus, bool, error) {

	// A terminal dependent is never rewritten by the propagation.
	if task.Status.IsTerminal() {
		return task.Status, false, nil
	}

	switch outcome {
	case domain.TaskStatusFailed, domain.TaskStatusCancelled:
		if task.Status == domain.TaskStatusBlocked {
			// The operator hold is already a block; the propagation keeps
			// it and does not create a new revision.
			return task.Status, false, nil
		}
		return domain.TaskStatusBlocked, true, nil

	case domain.TaskStatusDone:
		// An explicit operator hold survives a dependency completion.
		if task.Status == domain.TaskStatusBlocked {
			return task.Status, false, nil
		}
		satisfied, err := p.dependenciesSatisfied(ctx, tx, task.ID)
		if err != nil {
			return task.Status, false, err
		}
		if satisfied && task.Status == domain.TaskStatusPending {
			return domain.TaskStatusReady, true, nil
		}
		return task.Status, false, nil
	}

	return task.Status, false, nil
}

// dependenciesSatisfied reports whether every dependency of the task is done.
func (p *Propagator) dependenciesSatisfied(ctx context.Context, tx pgx.Tx,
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
