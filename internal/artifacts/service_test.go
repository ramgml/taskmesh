//go:build integration

package artifacts_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"testing"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	service   *artifacts.Service
	claims    *claim.Service
	tasks     *tasks.Service
	harness   *testkit.Harness
	principal *auth.Principal
	storage   *artifacts.LocalStorage
	root      string
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()

	store := pgauth.NewStore(h.Pool)
	project, err := store.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	agent, err := store.CreateAgent(ctx, domain.Agent{
		ProjectID: project.ID,
		Name:      "worker",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead, domain.ScopeTasksCreate,
			domain.ScopeTasksExecute,
		},
		TokenHash: "hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	root := t.TempDir()
	storage, err := artifacts.NewLocalStorage(root)
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	return &fixture{
		service: artifacts.NewService(h.Pool, storage),
		claims:  claim.NewService(h.Pool),
		tasks:   tasks.NewService(h.Pool),
		harness: h,
		principal: &auth.Principal{
			AgentID:   agent.ID,
			ProjectID: project.ID,
			Name:      agent.Name,
			Scopes:    agent.Scopes,
		},
		storage: storage,
		root:    root,
	}
}

// claimTask creates a task and claims it.
func (f *fixture) claimTask(t *testing.T) domain.Run {
	t.Helper()
	ctx := context.Background()

	task, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{Title: "work"})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	result, err := f.claims.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return *result.Run
}

func TestCreateStagesTheArtifact(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)

	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", MediaType: "text/plain",
		Content: bytes.NewReader([]byte("hello")),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if artifact.State != domain.ArtifactStateStaged {
		t.Fatalf("state = %q", artifact.State)
	}
	if artifact.Size != 5 {
		t.Fatalf("size = %d", artifact.Size)
	}
	if artifact.SHA256 == "" {
		t.Fatal("the checksum must be computed")
	}
}

func TestFinalizePublishesTheArtifact(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)
	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	finalized, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID, SHA256: artifact.SHA256,
	})
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if finalized.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q", finalized.State)
	}

	// A second finalization is rejected.
	_, err = f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID,
	})
	if domain.CodeOf(err) != domain.CodeInvalidState {
		t.Fatalf("code = %q, want invalid_state", domain.CodeOf(err))
	}
}

func TestFinalizeRejectsAWrongChecksum(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)
	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	_, err = f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID, SHA256: "0000",
	})
	if domain.CodeOf(err) != domain.CodeArtifactChecksum {
		t.Fatalf("code = %q, want artifact_checksum_mismatch", domain.CodeOf(err))
	}
}

func TestGetReturnsTheContent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)
	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if _, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID,
	}); err != nil {
		t.Fatalf("Finalize: %v", err)
	}

	_, content, err := f.service.Get(ctx, f.principal, artifact.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer func() { _ = content.Close() }()

	data, err := io.ReadAll(content)
	if err != nil {
		t.Fatalf("read content: %v", err)
	}
	if string(data) != "hello" {
		t.Fatalf("content = %q", data)
	}
}

func TestGetRejectsAnUnfinalizedArtifact(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)
	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	_, _, err = f.service.Get(ctx, f.principal, artifact.ID)
	if domain.CodeOf(err) != domain.CodeArtifactNotFinalized {
		t.Fatalf("code = %q, want artifact_not_finalized", domain.CodeOf(err))
	}
}

func TestCreateRejectsOversizedContent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)

	large := bytes.Repeat([]byte("a"), int(artifacts.MaxSmallArtifactBytes)+1)
	_, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "big.bin", Content: bytes.NewReader(large), Small: true,
	})
	if domain.CodeOf(err) != domain.CodeArtifactTooLarge {
		t.Fatalf("code = %q, want artifact_too_large", domain.CodeOf(err))
	}

	// The rejected upload leaves no content behind.
	entries, err := os.ReadDir(f.root)
	if err != nil {
		t.Fatalf("read storage: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("storage entries = %d, want 0", len(entries))
	}
}

func TestFinalizeAfterTakeoverIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)
	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	_, err = f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET status = 'expired', finished_at = now() WHERE id = $1`, run.ID)
	if err != nil {
		t.Fatalf("expire run: %v", err)
	}

	_, err = f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID,
	})
	if domain.CodeOf(err) != domain.CodeInvalidState {
		t.Fatalf("code = %q, want invalid_state", domain.CodeOf(err))
	}
}

func TestCreateRejectsAForeignRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)
	other := &auth.Principal{
		AgentID:   domain.NewAgentID(),
		ProjectID: f.principal.ProjectID,
		Scopes:    f.principal.Scopes,
	}

	_, err := f.service.Create(ctx, other, artifacts.CreateRequest{
		RunID: run.ID, Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
	})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}
