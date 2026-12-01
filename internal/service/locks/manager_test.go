//go:build integration

package locks_test

import (
	"context"
	"sync"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/locks"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	manager *locks.Manager
	harness *testkit.Harness
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	return &fixture{manager: locks.NewManager(h.Pool), harness: h}
}

// createRun stores a task and a run that can own locks.
func (f *fixture) createRun(t *testing.T) (domain.TaskID, domain.RunID) {
	t.Helper()
	ctx := context.Background()

	projectID := domain.NewProjectID()
	agentID := domain.NewAgentID()
	taskID := domain.NewTaskID()
	runID := domain.NewRunID()

	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, projectID.String())
	if err != nil {
		t.Fatalf("insert project: %v", err)
	}
	_, err = f.harness.Pool.Exec(ctx,
		`INSERT INTO agents (id, project_id, name, token_hash) VALUES ($1, $2, 'a', $3)`,
		agentID, projectID, agentID.String())
	if err != nil {
		t.Fatalf("insert agent: %v", err)
	}
	_, err = f.harness.Pool.Exec(ctx,
		`INSERT INTO tasks (id, project_id, title, status, created_by)
		 VALUES ($1, $2, 'task', 'running', $3)`, taskID, projectID, agentID)
	if err != nil {
		t.Fatalf("insert task: %v", err)
	}
	_, err = f.harness.Pool.Exec(ctx,
		`INSERT INTO task_runs (id, task_id, task_revision, task_snapshot, agent_id, attempt,
		 fencing_token, status, lease_expires_at, started_at)
		 VALUES ($1, $2, 1, $3::jsonb, $4, 1, 1, 'active', now() + interval '1 hour', now())`,
		runID, taskID, `{"revision":1,"title":"task"}`, agentID)
	if err != nil {
		t.Fatalf("insert run: %v", err)
	}
	return taskID, runID
}

// acquire runs the acquisition in its own transaction.
func (f *fixture) acquire(t *testing.T, req locks.AcquireRequest) error {
	t.Helper()
	ctx := context.Background()
	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := f.manager.Acquire(ctx, tx, req); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// release releases the locks of a run in its own transaction.
func (f *fixture) release(t *testing.T, runID domain.RunID) error {
	t.Helper()
	ctx := context.Background()
	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if err := f.manager.ReleaseRun(ctx, tx, runID); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func TestWriteLockBlocksAnotherWriteLock(t *testing.T) {
	f := newFixture(t)
	_, first := f.createRun(t)
	_, second := f.createRun(t)

	err := f.acquire(t, locks.AcquireRequest{
		RunID: first, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeWrite,
	})
	if err != nil {
		t.Fatalf("acquire first: %v", err)
	}

	err = f.acquire(t, locks.AcquireRequest{
		RunID: second, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeWrite,
	})
	if domain.CodeOf(err) != domain.CodeWorkspaceBusy {
		t.Fatalf("code = %q, want workspace_busy", domain.CodeOf(err))
	}
}

func TestWriteLockBlocksReadLock(t *testing.T) {
	f := newFixture(t)
	_, first := f.createRun(t)
	_, second := f.createRun(t)

	if err := f.acquire(t, locks.AcquireRequest{
		RunID: first, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeWrite,
	}); err != nil {
		t.Fatalf("acquire first: %v", err)
	}

	err := f.acquire(t, locks.AcquireRequest{
		RunID: second, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeRead,
	})
	if domain.CodeOf(err) != domain.CodeWorkspaceBusy {
		t.Fatalf("code = %q, want workspace_busy", domain.CodeOf(err))
	}
}

func TestReadLockBlocksWriteLock(t *testing.T) {
	f := newFixture(t)
	_, first := f.createRun(t)
	_, second := f.createRun(t)

	if err := f.acquire(t, locks.AcquireRequest{
		RunID: first, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeRead,
	}); err != nil {
		t.Fatalf("acquire first: %v", err)
	}

	err := f.acquire(t, locks.AcquireRequest{
		RunID: second, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeWrite,
	})
	if domain.CodeOf(err) != domain.CodeWorkspaceBusy {
		t.Fatalf("code = %q, want workspace_busy", domain.CodeOf(err))
	}
}

func TestCompatibleReadLocksAreAllowed(t *testing.T) {
	f := newFixture(t)
	_, first := f.createRun(t)
	_, second := f.createRun(t)

	if err := f.acquire(t, locks.AcquireRequest{
		RunID: first, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeRead,
	}); err != nil {
		t.Fatalf("acquire first: %v", err)
	}
	if err := f.acquire(t, locks.AcquireRequest{
		RunID: second, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeRead,
	}); err != nil {
		t.Fatalf("compatible read lock must be allowed: %v", err)
	}
}

func TestDifferentWorkspacesDoNotConflict(t *testing.T) {
	f := newFixture(t)
	_, first := f.createRun(t)
	_, second := f.createRun(t)

	if err := f.acquire(t, locks.AcquireRequest{
		RunID: first, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "a",
		WorkspaceMode: domain.LockModeWrite,
	}); err != nil {
		t.Fatalf("acquire first: %v", err)
	}
	if err := f.acquire(t, locks.AcquireRequest{
		RunID: second, TaskID: domain.NewTaskID(),
		HostID: "host", WorkspaceID: "b",
		WorkspaceMode: domain.LockModeWrite,
	}); err != nil {
		t.Fatalf("a different workspace must not conflict: %v", err)
	}
}

func TestExclusiveResourceBelongsToOneRun(t *testing.T) {
	f := newFixture(t)
	taskID, first := f.createRun(t)
	_, second := f.createRun(t)

	if err := f.acquire(t, locks.AcquireRequest{
		RunID: first, TaskID: taskID,
		Resources: []string{"deploy:staging"},
	}); err != nil {
		t.Fatalf("acquire first: %v", err)
	}

	err := f.acquire(t, locks.AcquireRequest{
		RunID: second, TaskID: taskID,
		Resources: []string{"deploy:staging"},
	})
	if domain.CodeOf(err) != domain.CodeResourceBusy {
		t.Fatalf("code = %q, want resource_busy", domain.CodeOf(err))
	}
}

func TestReleaseIsIdempotent(t *testing.T) {
	f := newFixture(t)
	taskID, runID := f.createRun(t)

	if err := f.acquire(t, locks.AcquireRequest{
		RunID: runID, TaskID: taskID,
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeWrite,
		Resources:     []string{"deploy:staging"},
	}); err != nil {
		t.Fatalf("acquire: %v", err)
	}

	if err := f.release(t, runID); err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := f.release(t, runID); err != nil {
		t.Fatalf("the release must be idempotent: %v", err)
	}

	// The locks are free again.
	_, other := f.createRun(t)
	if err := f.acquire(t, locks.AcquireRequest{
		RunID: other, TaskID: taskID,
		HostID: "host", WorkspaceID: "workspace",
		WorkspaceMode: domain.LockModeWrite,
		Resources:     []string{"deploy:staging"},
	}); err != nil {
		t.Fatalf("the locks must be released: %v", err)
	}
}

func TestConcurrentWriteLocksLeaveOneOwner(t *testing.T) {
	f := newFixture(t)
	_, first := f.createRun(t)
	_, second := f.createRun(t)

	var wg sync.WaitGroup
	results := make(chan error, 2)
	for _, runID := range []domain.RunID{first, second} {
		wg.Add(1)
		go func(id domain.RunID) {
			defer wg.Done()
			results <- f.acquire(t, locks.AcquireRequest{
				RunID: id, TaskID: domain.NewTaskID(),
				HostID: "host", WorkspaceID: "workspace",
				WorkspaceMode: domain.LockModeWrite,
			})
		}(runID)
	}
	wg.Wait()
	close(results)

	accepted, busy := 0, 0
	for err := range results {
		switch {
		case err == nil:
			accepted++
		case domain.CodeOf(err) == domain.CodeWorkspaceBusy:
			busy++
		default:
			t.Fatalf("unexpected error: %v", err)
		}
	}
	if accepted != 1 || busy != 1 {
		t.Fatalf("accepted = %d, busy = %d; want 1 and 1", accepted, busy)
	}
}

func TestConcurrentReadAndWriteLocksAreCompatible(t *testing.T) {
	f := newFixture(t)
	_, first := f.createRun(t)
	_, second := f.createRun(t)

	var wg sync.WaitGroup
	results := make(chan error, 2)
	wg.Add(1)
	go func() {
		defer wg.Done()
		results <- f.acquire(t, locks.AcquireRequest{
			RunID: first, TaskID: domain.NewTaskID(),
			HostID: "host", WorkspaceID: "workspace",
			WorkspaceMode: domain.LockModeRead,
		})
	}()
	wg.Add(1)
	go func() {
		defer wg.Done()
		results <- f.acquire(t, locks.AcquireRequest{
			RunID: second, TaskID: domain.NewTaskID(),
			HostID: "host", WorkspaceID: "workspace",
			WorkspaceMode: domain.LockModeRead,
		})
	}()
	wg.Wait()
	close(results)

	for err := range results {
		if err != nil {
			t.Fatalf("compatible read locks must be allowed: %v", err)
		}
	}
}

func TestWorkspaceBindingIsRequiredForWorkspaceMode(t *testing.T) {
	f := newFixture(t)
	_, runID := f.createRun(t)

	err := f.acquire(t, locks.AcquireRequest{
		RunID: runID, TaskID: domain.NewTaskID(),
		WorkspaceMode: domain.LockModeWrite,
	})
	if domain.CodeOf(err) != domain.CodeWorkspaceRequired {
		t.Fatalf("code = %q, want workspace_required", domain.CodeOf(err))
	}
}

func TestResourceConflictIsReported(t *testing.T) {
	f := newFixture(t)
	taskID, first := f.createRun(t)
	_, second := f.createRun(t)

	if err := f.acquire(t, locks.AcquireRequest{
		RunID: first, TaskID: taskID,
		Resources: []string{"db:crm-schema"},
	}); err != nil {
		t.Fatalf("acquire: %v", err)
	}

	ctx := context.Background()
	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	conflicts, err := f.manager.Check(ctx, tx, locks.AcquireRequest{
		RunID: second, TaskID: taskID,
		Resources: []string{"db:crm-schema"},
	})
	if err != nil {
		t.Fatalf("Check: %v", err)
	}
	if len(conflicts.BusyResources) != 1 || conflicts.BusyResources[0] != "db:crm-schema" {
		t.Fatalf("busy resources = %v", conflicts.BusyResources)
	}
}
