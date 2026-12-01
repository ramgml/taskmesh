//go:build integration

package tasks_test

import (
	"context"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
)

// setStatus forces a task status for the fixtures of the propagation tests.
//
// The production code changes the status only through the specialized
// commands; the fixtures need a task in a given state without a claim
// implementation.
func (f *fixture) setStatus(t *testing.T, id domain.TaskID, status domain.TaskStatus) {
	t.Helper()
	_, err := f.pool.Pool.Exec(context.Background(),
		`UPDATE tasks SET status = $2, updated_at = now() WHERE id = $1`,
		id, string(status))
	if err != nil {
		t.Fatalf("setStatus: %v", err)
	}
}

// propagate runs the dependency propagation for a task inside a transaction.
func (f *fixture) propagate(t *testing.T, id domain.TaskID, outcome domain.TaskStatus) {
	t.Helper()
	tx, err := f.pool.Pool.Begin(context.Background())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	if err := f.propagator.Propagate(context.Background(), tx, id, outcome); err != nil {
		t.Fatalf("Propagate: %v", err)
	}
	if err := tx.Commit(context.Background()); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestPropagationMovesDirectDependentToReady(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	dependent, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if dependent.Status != domain.TaskStatusPending {
		t.Fatalf("status = %q, want pending", dependent.Status)
	}

	f.setStatus(t, dependency.ID, domain.TaskStatusDone)
	f.propagate(t, dependency.ID, domain.TaskStatusDone)

	refreshed, err := f.service.Get(ctx, f.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", refreshed.Status)
	}
}

func TestPropagationMovesTransitiveDependentToReady(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	second, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{first.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	third, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "third", DependsOn: []domain.TaskID{second.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	f.setStatus(t, first.ID, domain.TaskStatusDone)
	f.propagate(t, first.ID, domain.TaskStatusDone)

	refreshedSecond, err := f.service.Get(ctx, f.principal, second.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshedSecond.Status != domain.TaskStatusReady {
		t.Fatalf("second status = %q, want ready", refreshedSecond.Status)
	}

	refreshedThird, err := f.service.Get(ctx, f.principal, third.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshedThird.Status != domain.TaskStatusPending {
		t.Fatalf("third status = %q, want pending", refreshedThird.Status)
	}
}

func TestPropagationBlocksDependentsOnFailure(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	second, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{first.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	third, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "third", DependsOn: []domain.TaskID{second.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	f.setStatus(t, first.ID, domain.TaskStatusFailed)
	f.propagate(t, first.ID, domain.TaskStatusFailed)

	for _, id := range []domain.TaskID{second.ID, third.ID} {
		refreshed, err := f.service.Get(ctx, f.principal, id)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if refreshed.Status != domain.TaskStatusBlocked {
			t.Fatalf("status = %q, want blocked", refreshed.Status)
		}
	}
}

func TestPropagationBlocksDependentsOnCancellation(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	second, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{first.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	f.setStatus(t, first.ID, domain.TaskStatusCancelled)
	f.propagate(t, first.ID, domain.TaskStatusCancelled)

	refreshed, err := f.service.Get(ctx, f.principal, second.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusBlocked {
		t.Fatalf("status = %q, want blocked", refreshed.Status)
	}
}

func TestPropagationKeepsOperatorHold(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	second, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{first.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// The operator holds the dependent explicitly.
	f.setStatus(t, second.ID, domain.TaskStatusBlocked)

	f.setStatus(t, first.ID, domain.TaskStatusDone)
	f.propagate(t, first.ID, domain.TaskStatusDone)

	refreshed, err := f.service.Get(ctx, f.principal, second.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusBlocked {
		t.Fatalf("status = %q, want blocked", refreshed.Status)
	}
}

func TestPropagationKeepsPendingWhenAnotherDependencyIsUnfinished(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	second, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "second"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	third, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "third", DependsOn: []domain.TaskID{first.ID, second.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	f.setStatus(t, first.ID, domain.TaskStatusDone)
	f.propagate(t, first.ID, domain.TaskStatusDone)

	refreshed, err := f.service.Get(ctx, f.principal, third.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusPending {
		t.Fatalf("status = %q, want pending", refreshed.Status)
	}
}
