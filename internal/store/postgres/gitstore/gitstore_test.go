//go:build integration

package gitstore_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/gitstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	repo      *gitstore.Repository
	profileID domain.GitProfileID
	runID     domain.RunID
	harness   *testkit.Harness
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
		[]any{projectID, "task", "running", agentID})
	profileID := h.InsertRow("project_git_profiles",
		[]string{"project_id", "name", "source_remote", "result_remote", "target_branch"},
		[]any{projectID, "default", "git@example.com:src.git",
			"git@example.com:res.git", "main"})

	runID := domain.NewRunID()
	h.InsertRow("task_runs",
		[]string{"id", "task_id", "task_revision", "task_snapshot", "agent_id", "attempt",
			"fencing_token", "status", "lease_expires_at"},
		[]any{string(runID), taskID, 1, `{}`, agentID, 1, 1, "active",
			h.DBTime().Add(300000000000)})

	return fixture{
		repo:      gitstore.NewRepository(h.Pool),
		profileID: domain.GitProfileID(profileID),
		runID:     runID,
		harness:   h,
	}
}

func (f fixture) manifest() gitstore.Manifest {
	return gitstore.Manifest{
		RunID:        f.runID,
		GitProfileID: f.profileID,
		Delivery:     domain.GitDeliveryRemote,
		BaseCommit:   "base0000000000000000000000000000000000",
		HeadCommit:   "head0000000000000000000000000000000000",
		ResultRef:    "refs/heads/taskmesh/task-1",
		TargetBranch: "main",
		Checks:       []string{"build"},
		Verification: domain.VerificationSelfReported,
	}
}

func TestSaveAndReadManifest(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	saved, err := f.repo.Save(ctx, tx, f.manifest())
	if err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.ByRun(ctx, f.runID)
	if err != nil {
		t.Fatalf("ByRun: %v", err)
	}
	if loaded.HeadCommit != saved.HeadCommit {
		t.Fatalf("head = %q", loaded.HeadCommit)
	}
	if loaded.BaseCommit != saved.BaseCommit {
		t.Fatalf("base = %q", loaded.BaseCommit)
	}
	if loaded.ResultRef != saved.ResultRef {
		t.Fatalf("result ref = %q", loaded.ResultRef)
	}
	if len(loaded.Checks) != 1 || loaded.Checks[0] != "build" {
		t.Fatalf("checks = %v", loaded.Checks)
	}
}

func TestManifestIsWrittenOnce(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Save(ctx, tx, f.manifest()); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	other := f.manifest()
	other.HeadCommit = "other000000000000000000000000000000000"

	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	_, err = f.repo.Save(ctx, tx2, other)
	if err == nil {
		t.Fatal("a second manifest of the same run must be rejected")
	}
	if !gitstore.IsUniqueViolation(err) {
		t.Fatalf("error is not a unique violation: %v", err)
	}
}

func TestResultRefIsUniquePerProfile(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Save(ctx, tx, f.manifest()); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// A second run with the same result ref must be rejected.
	secondRun := domain.NewRunID()
	f.harness.Exec(
		`INSERT INTO task_runs (id, task_id, task_revision, task_snapshot, agent_id,
			attempt, fencing_token, status, lease_expires_at)
		 SELECT $1, task_id, task_revision, task_snapshot, agent_id, 2, 2, 'succeeded',
		        now() + interval '5 minutes'
		 FROM task_runs WHERE id = $2`,
		string(secondRun), string(f.runID))

	conflict := f.manifest()
	conflict.RunID = secondRun

	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	_, err = f.repo.Save(ctx, tx2, conflict)
	if err == nil {
		t.Fatal("a duplicate result ref must be rejected")
	}
	if !gitstore.IsUniqueViolation(err) {
		t.Fatalf("error is not a unique violation: %v", err)
	}
}

func TestByResultRef(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Save(ctx, tx, f.manifest()); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.ByResultRef(ctx, f.profileID, "refs/heads/taskmesh/task-1")
	if err != nil {
		t.Fatalf("ByResultRef: %v", err)
	}
	if loaded.RunID != f.runID {
		t.Fatalf("run = %s", loaded.RunID)
	}
}

func TestIntegrationManifestIsPersisted(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	manifest := f.manifest()
	manifest.Integration = &domain.IntegrationManifest{
		InputResults: []domain.GitInputResult{
			{RunID: domain.NewRunID(), HeadCommit: "a"},
			{RunID: domain.NewRunID(), HeadCommit: "b"},
		},
		TargetBaseCommit:  "base",
		IntegrationCommit: "integration",
		Checks:            []string{"build"},
		Verification:      domain.VerificationSelfReported,
	}

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Save(ctx, tx, manifest); err != nil {
		t.Fatalf("Save: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.ByRun(ctx, f.runID)
	if err != nil {
		t.Fatalf("ByRun: %v", err)
	}
	if loaded.Integration == nil {
		t.Fatal("integration manifest is missing")
	}
	if len(loaded.Integration.InputResults) != 2 {
		t.Fatalf("input results = %+v", loaded.Integration.InputResults)
	}
	if loaded.Integration.IntegrationCommit != "integration" {
		t.Fatalf("integration commit = %q", loaded.Integration.IntegrationCommit)
	}
}
