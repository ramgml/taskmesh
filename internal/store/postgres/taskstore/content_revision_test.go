//go:build integration

package taskstore_test

import (
	"context"
	"testing"
	"testing/fstest"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/runstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// TestCreateStartsBothRevisionsAtOne verifies a new task starts with
// lifecycle revision 1 and content revision 1 (CR-1).
func TestCreateStartsBothRevisionsAtOne(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	created, err := f.repo.Create(ctx, f.task("first"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if created.Revision != 1 || created.ContentRevision != 1 {
		t.Fatalf("revision/content = %d/%d, want 1/1",
			created.Revision, created.ContentRevision)
	}
}

// TestLifecycleOnlyUpdateKeepsContentRevision verifies a state-only update
// grows only the lifecycle revision (CR-1).
func TestLifecycleOnlyUpdateKeepsContentRevision(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	created, err := f.repo.Create(ctx, f.task("first"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	changed := created
	changed.Status = domain.TaskStatusReady
	tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	updated, err := f.repo.Update(ctx, tx, created.ID, created.Revision, changed,
		taskstore.LifecycleOnly)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if updated.Revision != 2 || updated.ContentRevision != 1 {
		t.Fatalf("revision/content = %d/%d, want 2/1",
			updated.Revision, updated.ContentRevision)
	}
}

// TestContentChangeUpdateGrowsBothRevisions verifies a content update
// grows both counters atomically, and a stale lifecycle token reports
// both current numbers (CR-1).
func TestContentChangeUpdateGrowsBothRevisions(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	created, err := f.repo.Create(ctx, f.task("first"))
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	changed := created
	changed.Title = "second"
	tx, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	updated, err := f.repo.Update(ctx, tx, created.ID, created.Revision, changed,
		taskstore.ContentChange)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
	if updated.Revision != 2 || updated.ContentRevision != 2 {
		t.Fatalf("revision/content = %d/%d, want 2/2",
			updated.Revision, updated.ContentRevision)
	}

	// A stale expected lifecycle revision still conflicts, and the error
	// carries the current content revision too.
	tx2, err := f.harness.Pool.BeginTx(ctx, pgxTxOptions())
	if err != nil {
		t.Fatalf("begin tx2: %v", err)
	}
	defer func() { _ = tx2.Rollback(ctx) }()
	_, err = f.repo.Update(ctx, tx2, created.ID, created.Revision, changed,
		taskstore.ContentChange)
	if domain.CodeOf(err) != domain.CodeRevisionConflict {
		t.Fatalf("code = %q, want revision_conflict (err=%v)", domain.CodeOf(err), err)
	}
	if detail, ok := domain.DetailOf(err, "current_content_revision"); !ok || detail != int64(2) {
		t.Fatalf("current_content_revision = %v (ok=%v), want 2", detail, ok)
	}
}

// migrationFS builds an in-memory migration filesystem with the named
// real migration files from the embedded set.
func migrationFS(t *testing.T, names ...string) fstest.MapFS {
	t.Helper()
	out := fstest.MapFS{}
	for _, name := range names {
		data, err := migrations.FS.ReadFile(name)
		if err != nil {
			t.Fatalf("read migration %s: %v", name, err)
		}
		out[name] = &fstest.MapFile{Data: data}
	}
	return out
}

// TestMigration00005BackfillsContentRevision applies migrations up to
// 00004, inserts a legacy task at revision 5 with a run and a review,
// applies 00005 and verifies the backfill: content_revision = revision,
// the run snapshot gains content_revision, the lifecycle claim number is
// preserved in its own column, and the immutable review row is untouched
// (CR-1).
func TestMigration00005BackfillsContentRevision(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{
			FS: migrationFS(t,
				"00001_mvp_schema.sql",
				"00002_staged_retention.sql",
				"00003_salvaged_result.sql",
				"00004_observer_views.sql"),
			Dir: ".",
		},
	})
	ctx := context.Background()

	projectID := h.InsertRow("projects", []string{"name"}, []any{"p-legacy"})
	agentID := h.InsertRow("agents",
		[]string{"project_id", "name", "token_hash", "scopes", "capabilities"},
		[]any{projectID, "a-legacy", "hash", []string{"tasks:write"}, []string{"go"}})

	taskID := h.InsertRow("tasks",
		[]string{"id", "revision", "project_id", "title", "status", "created_by"},
		[]any{"00000000-0000-0000-0000-0000000000aa", 5, projectID, "legacy",
			"ready", agentID})
	runID := h.InsertRow("task_runs",
		[]string{"id", "task_id", "task_revision", "task_snapshot", "agent_id",
			"attempt", "fencing_token", "status", "lease_expires_at"},
		[]any{"00000000-0000-0000-0000-0000000000bb", taskID, 5,
			`{"revision":5,"title":"legacy","instructions":"","acceptance_criteria":[],"required_capabilities":[],"execution_policy":"any","review_policy":"none","workspace_mode":"none","exclusive_resources":[]}`,
			agentID, 1, 1, "active", "2999-01-01T00:00:00Z"})
	reviewID := h.InsertRow("task_reviews",
		[]string{"id", "task_id", "run_id", "task_revision", "reviewer_id", "decision"},
		[]any{"00000000-0000-0000-0000-0000000000cc", taskID, runID, 5, agentID, "approved"})

	if err := h.Migrate(testkit.MigrationSource{
		FS:  migrationFS(t, "00005_content_revision.sql"),
		Dir: ".",
	}); err != nil {
		t.Fatalf("apply 00005: %v", err)
	}

	repo := taskstore.NewRepository(h.Pool)
	task, err := repo.Get(ctx, domain.TaskID(taskID))
	if err != nil {
		t.Fatalf("Get task: %v", err)
	}
	if task.Revision != 5 || task.ContentRevision != 5 {
		t.Fatalf("revision/content = %d/%d, want 5/5",
			task.Revision, task.ContentRevision)
	}

	run, err := runstore.NewRepository(h.Pool).Get(ctx, domain.RunID(runID))
	if err != nil {
		t.Fatalf("Get run: %v", err)
	}
	if run.TaskRevision != 5 {
		t.Fatalf("run task_revision = %d, want 5 (legacy value kept)", run.TaskRevision)
	}
	if run.TaskLifecycleRevision == nil || *run.TaskLifecycleRevision != 5 {
		t.Fatalf("run task_lifecycle_revision = %v, want 5", run.TaskLifecycleRevision)
	}
	if run.TaskSnapshot.Revision != 5 || run.TaskSnapshot.ContentRevision != 5 {
		t.Fatalf("snapshot revision/content = %d/%d, want 5/5",
			run.TaskSnapshot.Revision, run.TaskSnapshot.ContentRevision)
	}

	// The immutable review keeps its stored task_revision.
	var reviewRevision int64
	if err := h.QueryRow(`SELECT task_revision FROM task_reviews WHERE id = $1`,
		reviewID).Scan(&reviewRevision); err != nil {
		t.Fatalf("read review: %v", err)
	}
	if reviewRevision != 5 {
		t.Fatalf("review task_revision = %d, want 5", reviewRevision)
	}

	// The check constraint rejects a zero content revision on raw writes.
	_, err = h.Pool.Exec(ctx,
		`INSERT INTO tasks (id, project_id, title, status, created_by, content_revision)
		 VALUES (gen_random_uuid(), $1, 'bad', 'pending', $2, 0)`, projectID, agentID)
	if err == nil {
		t.Fatal("insert with content_revision = 0 succeeded, want check violation")
	}
}
