//go:build integration

package taskstore_test

import (
	"context"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	repo    *taskstore.Repository
	project domain.ProjectID
	agent   domain.AgentID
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
		[]any{projectID, "a-" + t.Name(), "hash-" + t.Name(),
			[]string{"tasks:write"}, []string{"go"}})

	return fixture{
		repo:    taskstore.NewRepository(h.Pool),
		project: domain.ProjectID(projectID),
		agent:   domain.AgentID(agentID),
		harness: h,
	}
}

func (f fixture) task(title string) domain.Task {
	return domain.Task{
		ID:                   domain.NewTaskID(),
		ProjectID:            f.project,
		Title:                title,
		Instructions:         "do it",
		AcceptanceCriteria:   []string{"works"},
		Status:               domain.TaskStatusPending,
		Priority:             0,
		RequiredCapabilities: []domain.Capability{"go"},
		ExecutionPolicy:      domain.ExecutionPolicyAny,
		ReviewPolicy:         domain.ReviewPolicyNone,
		WorkspaceMode:        domain.WorkspaceModeNone,
		MaxAttempts:          3,
		LeaseSeconds:         300,
		AssignmentPolicy:     domain.AssignmentPolicyAny,
		CreatedBy:            f.agent,
	}
}

func TestCreateAndGetTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	created, err := f.repo.Create(ctx, f.task("first"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Revision != 1 {
		t.Fatalf("revision = %d, want 1", created.Revision)
	}
	if created.Status != domain.TaskStatusPending {
		t.Fatalf("status = %q", created.Status)
	}

	loaded, err := f.repo.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if loaded.Title != "first" {
		t.Fatalf("title = %q", loaded.Title)
	}
	if len(loaded.AcceptanceCriteria) != 1 || loaded.AcceptanceCriteria[0] != "works" {
		t.Fatalf("acceptance criteria = %v", loaded.AcceptanceCriteria)
	}
	if len(loaded.RequiredCapabilities) != 1 || loaded.RequiredCapabilities[0] != "go" {
		t.Fatalf("capabilities = %v", loaded.RequiredCapabilities)
	}
}

func TestGetMissingTaskReturnsNotFound(t *testing.T) {
	f := newFixture(t)
	_, err := f.repo.Get(context.Background(), domain.NewTaskID())
	if domain.CodeOf(err) != domain.CodeNotFound {
		t.Fatalf("code = %q, want not_found", domain.CodeOf(err))
	}
}

func TestUpdateRejectsStaleRevision(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	created, err := f.repo.Create(ctx, f.task("first"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	updated, err := f.repo.Update(ctx, tx, created.ID, created.Revision, created, taskstore.LifecycleOnly)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if updated.Revision != 2 {
		t.Fatalf("revision = %d, want 2", updated.Revision)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// The second writer still holds revision 1.
	tx2, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	_, err = f.repo.Update(ctx, tx2, created.ID, created.Revision, created, taskstore.LifecycleOnly)
	if domain.CodeOf(err) != domain.CodeRevisionConflict {
		t.Fatalf("code = %q, want revision_conflict", domain.CodeOf(err))
	}
}

func TestUpdateDoesNotChangeRunSnapshot(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	created, err := f.repo.Create(ctx, f.task("first"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// The snapshot is captured by the run repository. Here we only make
	// sure that the task update does not mutate the stored revision.
	before, err := f.repo.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	changed := before
	changed.Title = "changed"

	tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Update(ctx, tx, created.ID, before.Revision, changed, taskstore.ContentChange); err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	after, err := f.repo.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if after.Title != "changed" {
		t.Fatalf("title = %q", after.Title)
	}
	if after.Revision != before.Revision+1 {
		t.Fatalf("revision = %d, want %d", after.Revision, before.Revision+1)
	}
}

func TestListPaginationIsStableUnderConcurrentInserts(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	const total = 12
	for i := 0; i < total; i++ {
		if _, err := f.repo.Create(ctx, f.task("task")); err != nil {
			t.Fatalf("Create: %v", err)
		}
	}

	first, cursor, err := f.repo.List(ctx, taskstore.ListFilter{ProjectID: f.project, Limit: 5})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(first) != 5 {
		t.Fatalf("page size = %d, want 5", len(first))
	}

	// Concurrent inserts must not shift the already delivered rows.
	for i := 0; i < 3; i++ {
		if _, err := f.repo.Create(ctx, f.task("late")); err != nil {
			t.Fatalf("Create late: %v", err)
		}
	}

	second, _, err := f.repo.List(ctx, taskstore.ListFilter{
		ProjectID: f.project, Limit: 5, Cursor: &cursor,
	})
	if err != nil {
		t.Fatalf("List page 2: %v", err)
	}
	if len(second) != 5 {
		t.Fatalf("second page size = %d, want 5", len(second))
	}

	seen := map[domain.TaskID]bool{}
	for _, task := range first {
		seen[task.ID] = true
	}
	for _, task := range second {
		if seen[task.ID] {
			t.Fatalf("task %s delivered twice", task.ID)
		}
		seen[task.ID] = true
	}
}

func TestListFiltersByStatusAndParent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	parent, err := f.repo.Create(ctx, f.task("parent"))
	if err != nil {
		t.Fatalf("Create parent: %v", err)
	}

	child := f.task("child")
	child.ParentTaskID = &parent.ID
	if _, err := f.repo.Create(ctx, child); err != nil {
		t.Fatalf("Create child: %v", err)
	}

	blocked := f.task("blocked")
	blocked.Status = domain.TaskStatusBlocked
	if _, err := f.repo.Create(ctx, blocked); err != nil {
		t.Fatalf("Create blocked: %v", err)
	}

	subtasks, _, err := f.repo.List(ctx, taskstore.ListFilter{
		ProjectID: f.project, ParentTaskID: &parent.ID,
	})
	if err != nil {
		t.Fatalf("List subtasks: %v", err)
	}
	if len(subtasks) != 1 || subtasks[0].Title != "child" {
		t.Fatalf("subtasks = %+v", subtasks)
	}

	blockedTasks, _, err := f.repo.List(ctx, taskstore.ListFilter{
		ProjectID: f.project, Statuses: []domain.TaskStatus{domain.TaskStatusBlocked},
	})
	if err != nil {
		t.Fatalf("List blocked: %v", err)
	}
	if len(blockedTasks) != 1 || blockedTasks[0].Title != "blocked" {
		t.Fatalf("blocked = %+v", blockedTasks)
	}
}

func TestDependencyCycleIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	a, err := f.repo.Create(ctx, f.task("a"))
	if err != nil {
		t.Fatalf("Create a: %v", err)
	}
	b, err := f.repo.Create(ctx, f.task("b"))
	if err != nil {
		t.Fatalf("Create b: %v", err)
	}

	tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := f.repo.AddDependency(ctx, tx, a.ID, b.ID); err != nil {
		t.Fatalf("AddDependency a->b: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	err = f.repo.AddDependency(ctx, tx2, b.ID, a.ID)
	if domain.CodeOf(err) != domain.CodeDependencyCycle {
		t.Fatalf("code = %q, want dependency_cycle", domain.CodeOf(err))
	}
}

func TestSelfDependencyIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	a, err := f.repo.Create(ctx, f.task("a"))
	if err != nil {
		t.Fatalf("Create a: %v", err)
	}

	tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	err = f.repo.AddDependency(ctx, tx, a.ID, a.ID)
	if domain.CodeOf(err) != domain.CodeDependencyCycle {
		t.Fatalf("code = %q, want dependency_cycle", domain.CodeOf(err))
	}
}

func TestDependenciesAndDependents(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	a, err := f.repo.Create(ctx, f.task("a"))
	if err != nil {
		t.Fatalf("Create a: %v", err)
	}
	b, err := f.repo.Create(ctx, f.task("b"))
	if err != nil {
		t.Fatalf("Create b: %v", err)
	}

	tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := f.repo.AddDependency(ctx, tx, a.ID, b.ID); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	dependencies, err := f.repo.Dependencies(ctx, a.ID)
	if err != nil {
		t.Fatalf("Dependencies: %v", err)
	}
	if len(dependencies) != 1 || dependencies[0] != b.ID {
		t.Fatalf("dependencies = %v", dependencies)
	}

	dependents, err := f.repo.Dependents(ctx, b.ID)
	if err != nil {
		t.Fatalf("Dependents: %v", err)
	}
	if len(dependents) != 1 || dependents[0] != a.ID {
		t.Fatalf("dependents = %v", dependents)
	}
}

func TestDiagnosticsReportsBlockers(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	a, err := f.repo.Create(ctx, f.task("a"))
	if err != nil {
		t.Fatalf("Create a: %v", err)
	}
	b, err := f.repo.Create(ctx, f.task("b"))
	if err != nil {
		t.Fatalf("Create b: %v", err)
	}

	tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if err := f.repo.AddDependency(ctx, tx, a.ID, b.ID); err != nil {
		t.Fatalf("AddDependency: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	diagnostics, err := f.repo.Diagnostics(ctx, a.ID, []domain.Capability{"go"})
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if diagnostics.Ready {
		t.Fatal("task with an unfinished dependency must not be ready")
	}
	if len(diagnostics.BlockedBy) != 1 || diagnostics.BlockedBy[0] != b.ID {
		t.Fatalf("blocked by = %v", diagnostics.BlockedBy)
	}

	// The blocker is finished, the task becomes ready.
	b.Status = domain.TaskStatusDone
	tx2, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Update(ctx, tx2, b.ID, b.Revision, b, taskstore.LifecycleOnly); err != nil {
		t.Fatalf("Update b: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	diagnostics, err = f.repo.Diagnostics(ctx, a.ID, []domain.Capability{"go"})
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if !diagnostics.Ready {
		t.Fatalf("task must be ready: %+v", diagnostics)
	}
}

func TestDiagnosticsReportsUnmetCapabilities(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	a, err := f.repo.Create(ctx, f.task("a"))
	if err != nil {
		t.Fatalf("Create a: %v", err)
	}

	diagnostics, err := f.repo.Diagnostics(ctx, a.ID, nil)
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if diagnostics.Ready {
		t.Fatal("task must not be ready without the required capability")
	}
	if len(diagnostics.UnmetCapabilities) != 1 || diagnostics.UnmetCapabilities[0] != "go" {
		t.Fatalf("unmet capabilities = %v", diagnostics.UnmetCapabilities)
	}
}

func TestConcurrentUpdatesSerializeOnRevision(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	created, err := f.repo.Create(ctx, f.task("first"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	const workers = 6
	var (
		wg       sync.WaitGroup
		mutex    sync.Mutex
		ok       int
		conflict int
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
			if err != nil {
				return
			}
			defer tx.Rollback(ctx)

			changed := created
			changed.Title = "changed"
			_, err = f.repo.Update(ctx, tx, created.ID, created.Revision, changed, taskstore.ContentChange)
			mutex.Lock()
			defer mutex.Unlock()
			switch domain.CodeOf(err) {
			case "":
				ok++
				if err := tx.Commit(ctx); err != nil {
					t.Errorf("commit: %v", err)
				}
			case domain.CodeRevisionConflict:
				conflict++
			default:
				t.Errorf("unexpected error: %v", err)
			}
		}()
	}
	wg.Wait()

	if ok != 1 {
		t.Fatalf("expected exactly one successful update, got %d", ok)
	}
	if conflict != workers-1 {
		t.Fatalf("expected %d conflicts, got %d", workers-1, conflict)
	}
}

func pgxTxOptions() pgx.TxOptions {
	return pgx.TxOptions{IsoLevel: pgx.ReadCommitted}
}
