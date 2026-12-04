//go:build integration

package eventstore_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	repo    *eventstore.Repository
	taskID  domain.TaskID
	agentID domain.AgentID
	harness *testkit.Harness
}

func newFixture(t *testing.T) fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})

	projectID := h.InsertRow("projects", []string{"name"}, []any{"p-" + t.Name()})
	agentID := h.InsertRow("agents",
		[]string{"project_id", "name", "token_hash", "scopes", "capabilities"},
		[]any{projectID, "a-" + t.Name(), "hash-" + t.Name(), []string{"tasks:write"}, []string{}})
	taskID := h.InsertRow("tasks",
		[]string{"project_id", "title", "status", "created_by"},
		[]any{projectID, "task", "pending", agentID})

	return fixture{
		repo:    eventstore.NewRepository(h.Pool),
		taskID:  domain.TaskID(taskID),
		agentID: domain.AgentID(agentID),
		harness: h,
	}
}

func (f fixture) append(t *testing.T, eventType string, data map[string]any) eventstore.Event {
	t.Helper()
	ctx := context.Background()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	stored, err := f.repo.Append(ctx, tx, eventstore.Event{
		TaskID:  &f.taskID,
		AgentID: &f.agentID,
		Type:    eventType,
		Data:    data,
	})
	if err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	return stored
}

func TestAppendAssignsMonotonicCursor(t *testing.T) {
	f := newFixture(t)

	first := f.append(t, eventstore.TypeTaskCreated, map[string]any{"title": "task"})
	second := f.append(t, eventstore.TypeTaskClaimed, nil)

	if second.Cursor <= first.Cursor {
		t.Fatalf("cursor %d must be greater than %d", second.Cursor, first.Cursor)
	}
	if first.Cursor <= 0 {
		t.Fatalf("cursor = %d", first.Cursor)
	}
}

func TestListReturnsEventsAfterCursor(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first := f.append(t, eventstore.TypeTaskCreated, nil)
	f.append(t, eventstore.TypeTaskClaimed, nil)
	third := f.append(t, eventstore.TypeTaskCompleted, nil)

	events, err := f.repo.List(ctx, eventstore.Filter{After: first.Cursor})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
	if events[0].Cursor != first.Cursor+1 {
		t.Fatalf("first cursor = %d", events[0].Cursor)
	}
	if events[1].Cursor != third.Cursor {
		t.Fatalf("last cursor = %d", events[1].Cursor)
	}
}

func TestListFiltersByTypeAndTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	f.append(t, eventstore.TypeTaskCreated, nil)
	f.append(t, eventstore.TypeTaskClaimed, nil)
	f.append(t, eventstore.TypeRunProgress, nil)

	claimed, err := f.repo.List(ctx, eventstore.Filter{
		Types: []string{eventstore.TypeTaskClaimed},
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(claimed) != 1 || claimed[0].Type != eventstore.TypeTaskClaimed {
		t.Fatalf("claimed = %+v", claimed)
	}

	byTask, err := f.repo.List(ctx, eventstore.Filter{TaskID: &f.taskID})
	if err != nil {
		t.Fatalf("List by task: %v", err)
	}
	if len(byTask) != 3 {
		t.Fatalf("by task = %d, want 3", len(byTask))
	}
}

func TestListRespectsLimit(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	for i := 0; i < 5; i++ {
		f.append(t, eventstore.TypeRunProgress, nil)
	}

	events, err := f.repo.List(ctx, eventstore.Filter{Limit: 2})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(events) != 2 {
		t.Fatalf("events = %d, want 2", len(events))
	}
}

func TestLastCursor(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	cursor, err := f.repo.LastCursor(ctx)
	if err != nil {
		t.Fatalf("LastCursor: %v", err)
	}
	if cursor != 0 {
		t.Fatalf("cursor = %d, want 0", cursor)
	}

	last := f.append(t, eventstore.TypeTaskCreated, nil)
	cursor, err = f.repo.LastCursor(ctx)
	if err != nil {
		t.Fatalf("LastCursor: %v", err)
	}
	if cursor != last.Cursor {
		t.Fatalf("cursor = %d, want %d", cursor, last.Cursor)
	}
}

func TestEventDataRoundTrip(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	f.append(t, eventstore.TypeRunProgress, map[string]any{
		"message": "half done",
		"percent": 50,
	})

	events, err := f.repo.List(ctx, eventstore.Filter{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("events = %d", len(events))
	}
	if events[0].Data["message"] != "half done" {
		t.Fatalf("data = %+v", events[0].Data)
	}
}
