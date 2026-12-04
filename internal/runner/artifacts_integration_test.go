//go:build integration

package runner

import (
	"context"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/httpapi"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// artifactMutations is the number of the observable mutations of a run.
type artifactMutations struct {
	artifacts int
	events    int
	files     int
}

// TestUploadArtifactReplaysOnTheServer checks that the request key of the
// runner is understood by the real server and the real database: a repeated
// upload of the same content with the same derived key returns the stored
// artifact and creates no second artifact, file or event.
//
// The key is built by the runner itself, so the test couples the derivation
// to the fingerprint the server compares on a replay, and not only to a
// hand-written value.
func TestUploadArtifactReplaysOnTheServer(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()

	store := pgauth.NewStore(h.Pool)
	project, err := store.CreateProject(ctx, "runner")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	raw, hash, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	agent, err := store.CreateAgent(ctx, domain.Agent{
		ProjectID: project.ID,
		Name:      "runner",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead, domain.ScopeTasksCreate,
			domain.ScopeTasksExecute,
		},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
		TokenHash:    hash,
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	principal := &auth.Principal{
		AgentID:      agent.ID,
		ProjectID:    project.ID,
		Name:         agent.Name,
		Scopes:       agent.Scopes,
		Capabilities: agent.Capabilities,
	}

	root := t.TempDir()
	storage, err := artifacts.NewLocalStorage(root)
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}
	handler := httpapi.New(httpapi.Dependencies{
		Tasks:       tasks.NewService(h.Pool),
		Claims:      claim.NewService(h.Pool),
		Runs:        runs.NewService(h.Pool, runs.DefaultLimits()),
		Commands:    commands.NewService(h.Pool),
		Artifacts:   artifacts.NewService(h.Pool, storage),
		Auth:        &auth.Authenticator{Store: store},
		Health:      app.NewHealthHandler(h.Pool, 0, "test"),
		Limits:      httpapi.Limits{MaxRequestBytes: 1 << 20, RateLimitPerMinute: 600, RateBurst: 600},
		RateLimiter: ratelimit.New(600, 600),
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	task, err := tasks.NewService(h.Pool).Create(ctx, principal, tasks.CreateRequest{Title: "the upload"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	claimed, err := claim.NewService(h.Pool).Claim(ctx, principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Run == nil {
		t.Fatal("the task must be claimed")
	}

	client := &client{baseURL: server.URL, token: raw, http: server.Client()}
	runID := string(claimed.Run.ID)
	const name, mediaType = "workspace.tar.gz", "application/gzip"
	content := []byte("the artifact content\n")

	first, err := client.uploadArtifact(ctx, runID, name, mediaType, content,
		int64(claimed.Run.FencingToken))
	if err != nil {
		t.Fatalf("the upload failed: %v", err)
	}
	if first.ID == "" {
		t.Fatal("the upload returned no artifact")
	}

	before := readArtifactMutations(t, h, root, claimed.Run.ID)
	if before.artifacts != 1 || before.files != 1 {
		t.Fatalf("mutations after the upload = %+v, want one artifact and one file", before)
	}

	replay, err := client.uploadArtifact(ctx, runID, name, mediaType, content,
		int64(claimed.Run.FencingToken))
	if err != nil {
		t.Fatalf("the replay failed: %v", err)
	}
	if replay.ID != first.ID {
		t.Fatalf("the replay returned the artifact %q, want %q", replay.ID, first.ID)
	}
	if after := readArtifactMutations(t, h, root, claimed.Run.ID); after != before {
		t.Fatalf("mutations after the replay = %+v, want %+v", after, before)
	}
}

// readArtifactMutations reads the artifacts, the events and the files of a run.
func readArtifactMutations(t *testing.T, h *testkit.Harness, root string,
	runID domain.RunID) artifactMutations {

	t.Helper()
	ctx := context.Background()

	var mutations artifactMutations
	if err := h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM artifacts WHERE run_id = $1`, runID).
		Scan(&mutations.artifacts); err != nil {
		t.Fatalf("count artifacts: %v", err)
	}
	if err := h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_events WHERE run_id = $1`, runID).
		Scan(&mutations.events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	err := filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			mutations.files++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk the storage: %v", err)
	}
	return mutations
}
