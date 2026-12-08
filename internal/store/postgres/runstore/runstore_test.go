//go:build integration

package runstore_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/runstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	repo    *runstore.Repository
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
		repo:    runstore.NewRepository(h.Pool),
		taskID:  domain.TaskID(taskID),
		agentID: domain.AgentID(agentID),
		harness: h,
	}
}

func (f fixture) run() domain.Run {
	return domain.Run{
		ID:           domain.NewRunID(),
		TaskID:       f.taskID,
		TaskRevision: 1,
		TaskSnapshot: domain.TaskSnapshot{
			Revision:     1,
			Title:        "task",
			Instructions: "do it",
		},
		AgentID:           f.agentID,
		Attempt:           1,
		FencingToken:      1,
		Status:            domain.RunStatusActive,
		LeaseExpiresAt:    time.Now().Add(5 * time.Minute),
		VerificationLevel: domain.VerificationSelfReported,
	}
}

func TestCreateAndGetRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	created, err := f.repo.Create(ctx, tx, run)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if loaded.TaskID != f.taskID {
		t.Fatalf("task id = %s", loaded.TaskID)
	}
	if loaded.Status != domain.RunStatusActive {
		t.Fatalf("status = %q", loaded.Status)
	}
	if loaded.TaskSnapshot.Title != "task" {
		t.Fatalf("snapshot = %+v", loaded.TaskSnapshot)
	}
}

func TestRunSnapshotIsImmutable(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, run); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// The task is updated after the run started. The snapshot of the run
	// must not change.
	f.harness.Exec(`UPDATE tasks SET revision = revision + 1, title = 'changed' WHERE id = $1`,
		f.taskID)

	loaded, err := f.repo.Get(ctx, run.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if loaded.TaskSnapshot.Title != "task" {
		t.Fatalf("snapshot changed: %+v", loaded.TaskSnapshot)
	}
	if loaded.TaskRevision != 1 {
		t.Fatalf("task revision = %d", loaded.TaskRevision)
	}
}

func TestOnlyOneActiveRunPerTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, first); err != nil {
		t.Fatalf("Create first: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	second := f.run()
	second.Attempt = 2
	second.FencingToken = 2
	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	_, err = f.repo.Create(ctx, tx2, second)
	if err == nil {
		t.Fatal("a second active run must be rejected")
	}
}

func TestSetStatusOnlyFromExpectedStates(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, run); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	updated, err := f.repo.SetStatus(ctx, tx2, run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusSucceeded, true)
	if err != nil {
		t.Fatalf("SetStatus: %v", err)
	}
	if updated.Status != domain.RunStatusSucceeded {
		t.Fatalf("status = %q", updated.Status)
	}
	if updated.FinishedAt == nil {
		t.Fatal("finished_at must be set")
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// The run is finished, a second transition must fail.
	tx3, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx3.Rollback(ctx)

	_, err = f.repo.SetStatus(ctx, tx3, run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusFailed, true)
	if domain.CodeOf(err) != domain.CodeInvalidState {
		t.Fatalf("code = %q, want invalid_state", domain.CodeOf(err))
	}
}

func TestSetResultStoresOutcome(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, run); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	result := &domain.RunResult{
		Outcome: "success",
		Summary: "all good",
		Checks:  []domain.Check{{Name: "build", Status: "passed"}},
	}

	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	updated, err := f.repo.SetResult(ctx, tx2, run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusSucceeded,
		result, nil, nil)
	if err != nil {
		t.Fatalf("SetResult: %v", err)
	}
	if updated.Result == nil || updated.Result.Outcome != "success" {
		t.Fatalf("result = %+v", updated.Result)
	}
	if len(updated.Result.Checks) != 1 || updated.Result.Checks[0].Name != "build" {
		t.Fatalf("checks = %+v", updated.Result.Checks)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestSetResultStoresSalvaged(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, run); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	bundle := domain.NewArtifactID()
	salvaged := &domain.RunSalvaged{
		BaseCommit:       strings.Repeat("a", 40),
		HeadCommit:       strings.Repeat("b", 40),
		ResultRef:        "refs/heads/taskmesh/task/run",
		Delivery:         domain.GitDeliveryBundle,
		BundleArtifactID: &bundle,
	}
	runError := &domain.RunError{Code: "temporary", Message: "flaky", Retryable: true}

	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.SetResult(ctx, tx2, run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusFailed,
		nil, runError, salvaged); err != nil {
		t.Fatalf("SetResult: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.Get(ctx, run.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if loaded.Result != nil {
		t.Fatalf("the salvage is stored as the result: %+v", loaded.Result)
	}
	if loaded.Salvaged == nil {
		t.Fatal("the salvage is not read back")
	}
	if loaded.Salvaged.HeadCommit != salvaged.HeadCommit ||
		loaded.Salvaged.Delivery != domain.GitDeliveryBundle {
		t.Fatalf("salvage = %+v", loaded.Salvaged)
	}
	if loaded.Salvaged.BundleArtifactID == nil || *loaded.Salvaged.BundleArtifactID != bundle {
		t.Fatalf("bundle artifact = %v", loaded.Salvaged.BundleArtifactID)
	}
}

func TestSetResultWithoutSalvagedKeepsTheColumnEmpty(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, run); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	runError := &domain.RunError{Code: "temporary", Message: "flaky", Retryable: true}
	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.SetResult(ctx, tx2, run.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusFailed,
		nil, runError, nil); err != nil {
		t.Fatalf("SetResult: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.Get(ctx, run.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if loaded.Salvaged != nil {
		t.Fatalf("a plain failure has a salvage: %+v", loaded.Salvaged)
	}
}

func TestSetLeaseOnlyForActiveRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, run); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	newLease := time.Now().Add(10 * time.Minute)
	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	updated, err := f.repo.SetLease(ctx, tx2, run.ID, newLease)
	if err != nil {
		t.Fatalf("SetLease: %v", err)
	}
	if !updated.LeaseExpiresAt.Equal(newLease.Truncate(time.Microsecond)) {
		t.Fatalf("lease = %v, want %v", updated.LeaseExpiresAt, newLease)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestExpiredActiveRunsUseDatabaseClock(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	run.LeaseExpiresAt = time.Now().Add(-time.Hour)
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, run); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	expired, err := f.repo.ExpiredActiveRuns(ctx, 10)
	if err != nil {
		t.Fatalf("ExpiredActiveRuns: %v", err)
	}
	if len(expired) != 1 || expired[0].ID != run.ID {
		t.Fatalf("expired = %+v", expired)
	}
}

func TestActiveByTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, run); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	active, err := f.repo.ActiveByTask(ctx, f.taskID)
	if err != nil {
		t.Fatalf("ActiveByTask: %v", err)
	}
	if active.ID != run.ID {
		t.Fatalf("active run = %s", active.ID)
	}
}

func TestContinuationLinkIsStored(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first := f.run()
	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx, first); err != nil {
		t.Fatalf("Create: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// The first run must be finished before a continuation may start.
	txFinish, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.SetStatus(ctx, txFinish, first.ID,
		[]domain.RunStatus{domain.RunStatusActive}, domain.RunStatusSucceeded, true); err != nil {
		t.Fatalf("SetStatus: %v", err)
	}
	if err := txFinish.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	second := f.run()
	second.Attempt = 2
	second.FencingToken = 2
	second.ContinuationOf = &first.ID
	tx2, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := f.repo.Create(ctx, tx2, second); err != nil {
		t.Fatalf("Create second: %v", err)
	}
	if err := tx2.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	loaded, err := f.repo.Get(ctx, second.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if loaded.ContinuationOf == nil || *loaded.ContinuationOf != first.ID {
		t.Fatalf("continuation = %v", loaded.ContinuationOf)
	}
}
