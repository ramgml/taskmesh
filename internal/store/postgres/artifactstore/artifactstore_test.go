//go:build integration

package artifactstore_test

import (
	"context"
	"testing"

	"github.com/jackc/pgx/v5"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/artifactstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	repo      *artifactstore.Repository
	projectID string
	runID     domain.RunID
	otherRun  domain.RunID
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

	runID := domain.NewRunID()
	h.InsertRow("task_runs",
		[]string{"id", "task_id", "task_revision", "task_snapshot", "agent_id", "attempt",
			"fencing_token", "status", "lease_expires_at"},
		[]any{string(runID), taskID, 1, `{}`, agentID, 1, 1, "active",
			h.DBTime().Add(300000000000)})

	otherRun := domain.NewRunID()
	h.InsertRow("task_runs",
		[]string{"id", "task_id", "task_revision", "task_snapshot", "agent_id", "attempt",
			"fencing_token", "status", "lease_expires_at"},
		[]any{string(otherRun), taskID, 1, `{}`, agentID, 2, 2, "succeeded",
			h.DBTime().Add(300000000000)})

	return fixture{
		repo:      artifactstore.NewRepository(h.Pool),
		projectID: projectID,
		runID:     runID,
		otherRun:  otherRun,
		harness:   h,
	}
}

func (f fixture) insertArtifact(t *testing.T, name, state string) domain.ArtifactID {
	t.Helper()
	id := domain.NewArtifactID()
	f.harness.Exec(
		`INSERT INTO artifacts (id, run_id, project_id, name, media_type, size, sha256, state)
		 VALUES ($1, $2, $3, $4, 'text/plain', 12, 'sha256-value', $5)`,
		string(id), string(f.runID), f.projectID, name, state)
	return id
}

func TestByIDReturnsMetadata(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	id := f.insertArtifact(t, "log.txt", domain.ArtifactStateFinalized)

	artifact, err := f.repo.ByID(ctx, id)
	if err != nil {
		t.Fatalf("ByID: %v", err)
	}
	if artifact.Name != "log.txt" {
		t.Fatalf("name = %q", artifact.Name)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q", artifact.State)
	}
	if artifact.SHA256 != "sha256-value" {
		t.Fatalf("sha256 = %q", artifact.SHA256)
	}
}

func TestByIDMissingReturnsNotFound(t *testing.T) {
	f := newFixture(t)
	_, err := f.repo.ByID(context.Background(), domain.NewArtifactID())
	if domain.CodeOf(err) != domain.CodeNotFound {
		t.Fatalf("code = %q, want not_found", domain.CodeOf(err))
	}
}

func TestValidateAcceptsFinalizedArtifactOfSameRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	id := f.insertArtifact(t, "log.txt", domain.ArtifactStateFinalized)

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	err = f.repo.Validate(ctx, tx, f.runID, []domain.ArtifactRef{{ArtifactID: id}})
	if err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestValidateRejectsUnfinalizedArtifact(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	id := f.insertArtifact(t, "log.txt", domain.ArtifactStateStaged)

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	err = f.repo.Validate(ctx, tx, f.runID, []domain.ArtifactRef{{ArtifactID: id}})
	if domain.CodeOf(err) != domain.CodeArtifactNotFinalized {
		t.Fatalf("code = %q, want artifact_not_finalized", domain.CodeOf(err))
	}
}

func TestValidateRejectsArtifactOfAnotherRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	id := domain.NewArtifactID()
	f.harness.Exec(
		`INSERT INTO artifacts (id, run_id, project_id, name, media_type, size, sha256, state)
		 VALUES ($1, $2, $3, 'other.txt', 'text/plain', 1, 'sha', 'finalized')`,
		string(id), string(f.otherRun), f.projectID)

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	err = f.repo.Validate(ctx, tx, f.runID, []domain.ArtifactRef{{ArtifactID: id}})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}

func TestValidateRejectsMissingArtifact(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	tx, err := f.harness.Pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	err = f.repo.Validate(ctx, tx, f.runID,
		[]domain.ArtifactRef{{ArtifactID: domain.NewArtifactID()}})
	if domain.CodeOf(err) != domain.CodeNotFound {
		t.Fatalf("code = %q, want not_found", domain.CodeOf(err))
	}
}

func TestByRunReturnsArtifactsOfRunOnly(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	f.insertArtifact(t, "a.txt", domain.ArtifactStateFinalized)
	f.insertArtifact(t, "b.txt", domain.ArtifactStateStaged)

	otherID := domain.NewArtifactID()
	f.harness.Exec(
		`INSERT INTO artifacts (id, run_id, project_id, name, media_type, size, sha256, state)
		 VALUES ($1, $2, $3, 'other.txt', 'text/plain', 1, 'sha', 'finalized')`,
		string(otherID), string(f.otherRun), f.projectID)

	artifacts, err := f.repo.ByRun(ctx, f.runID)
	if err != nil {
		t.Fatalf("ByRun: %v", err)
	}
	if len(artifacts) != 2 {
		t.Fatalf("artifacts = %d, want 2", len(artifacts))
	}
	for _, artifact := range artifacts {
		if artifact.RunID != f.runID {
			t.Fatalf("artifact %s belongs to %s", artifact.ID, artifact.RunID)
		}
	}
}
