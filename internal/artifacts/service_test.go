//go:build integration

package artifacts_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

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
	return newFixtureWithConns(t, 0)
}

// newFixtureWithConns creates the fixture on a pool of the given size. A zero
// size keeps the default of the test harness.
func newFixtureWithConns(t *testing.T, maxConns int32) *fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
		MaxConns:   maxConns,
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

// newAgent creates an executor agent of the given project and its principal.
func newAgent(t *testing.T, f *fixture, projectID domain.ProjectID, name,
	tokenHash string) *auth.Principal {
	t.Helper()
	var agentID domain.AgentID
	if err := f.harness.Pool.QueryRow(context.Background(),
		`INSERT INTO agents (project_id, name, scopes, token_hash)
		 VALUES ($1, $2, '{tasks_read,tasks_create,tasks_execute}', $3)
		 RETURNING id`, projectID, name, tokenHash).Scan(&agentID); err != nil {
		t.Fatalf("create agent %s: %v", name, err)
	}
	return &auth.Principal{
		AgentID:   agentID,
		ProjectID: projectID,
		Name:      name,
		Scopes: []domain.Scope{
			domain.ScopeTasksRead, domain.ScopeTasksCreate,
			domain.ScopeTasksExecute,
		},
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
		Content:    bytes.NewReader([]byte("hello")),
		RequestKey: "stage-1",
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
		RequestKey: "finalize-1",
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

	// A finalized artifact is immutable: a repeated finalization replays the
	// published artifact, so the replay of a lost upload response does not
	// fail on an artifact that the first request already finalized.
	replayed, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID,
	})
	if err != nil {
		t.Fatalf("repeated Finalize: %v", err)
	}
	if replayed != finalized {
		t.Fatalf("replayed artifact = %+v, want %+v", replayed, finalized)
	}

	// The repeated finalization does not publish the artifact twice.
	var events int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_events WHERE run_id = $1 AND type = 'artifact.finalized'`,
		run.ID).Scan(&events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 1 {
		t.Fatalf("finalized events = %d, want 1", events)
	}

	// A replayed finalization still verifies the reported checksum.
	_, err = f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID, SHA256: "0000",
	})
	if domain.CodeOf(err) != domain.CodeArtifactChecksum {
		t.Fatalf("code = %q, want artifact_checksum_mismatch", domain.CodeOf(err))
	}
}

func TestFinalizeRejectsAWrongChecksum(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)
	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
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
		RequestKey: "upload-1",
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
		RequestKey: "upload-1",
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
		RequestKey: "big-1",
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
		RequestKey: "upload-1",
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

	// The other agent exists in the database: the reservation of the
	// request key references the agent identity.
	var otherAgent domain.AgentID
	if err := f.harness.Pool.QueryRow(ctx,
		`INSERT INTO agents (project_id, name, scopes, token_hash)
		 VALUES ($1, 'other', '{tasks_execute}', 'other-token-hash')
		 RETURNING id`, f.principal.ProjectID).Scan(&otherAgent); err != nil {
		t.Fatalf("create the other agent: %v", err)
	}
	other := &auth.Principal{
		AgentID:   otherAgent,
		ProjectID: f.principal.ProjectID,
		Scopes:    f.principal.Scopes,
	}

	_, err := f.service.Create(ctx, other, artifacts.CreateRequest{
		RunID: run.ID, Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "foreign-1",
	})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}

// upload runs the public one-shot artifact upload: create and finalize.
func (f *fixture) upload(t *testing.T, req artifacts.CreateRequest) domain.Artifact {
	t.Helper()
	ctx := context.Background()

	artifact, err := f.service.Create(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	finalized, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID,
		SHA256:     artifact.SHA256,
		RequestKey: req.RequestKey,
	})
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	return finalized
}

// artifactRows returns the number of artifact rows of a run.
func (f *fixture) artifactRows(t *testing.T, runID domain.RunID) int {
	t.Helper()
	var count int
	if err := f.harness.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM artifacts WHERE run_id = $1`, runID).Scan(&count); err != nil {
		t.Fatalf("count artifacts: %v", err)
	}
	return count
}

// eventRows returns the number of events of a run of the given type.
func (f *fixture) eventRows(t *testing.T, runID domain.RunID, eventType string) int {
	t.Helper()
	var count int
	if err := f.harness.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM task_events WHERE run_id = $1 AND type = $2`,
		runID, eventType).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	return count
}

// storedFiles returns the number of files in the artifact storage.
func (f *fixture) storedFiles(t *testing.T) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(f.root, func(_ string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if !entry.IsDir() {
			count++
		}
		return nil
	})
	if err != nil {
		t.Fatalf("walk storage: %v", err)
	}
	return count
}

// sameJSON reports whether two artifacts render as the same JSON response.
func sameJSON(t *testing.T, first, second domain.Artifact) bool {
	t.Helper()
	firstJSON, err := json.Marshal(first)
	if err != nil {
		t.Fatalf("encode first artifact: %v", err)
	}
	secondJSON, err := json.Marshal(second)
	if err != nil {
		t.Fatalf("encode second artifact: %v", err)
	}
	return bytes.Equal(firstJSON, secondJSON)
}

func TestCreateRequiresARequestKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	run := f.claimTask(t)
	_, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}

	// Nothing is created without a request key.
	if rows := f.artifactRows(t, run.ID); rows != 0 {
		t.Fatalf("artifacts = %d, want 0", rows)
	}
	if files := f.storedFiles(t); files != 0 {
		t.Fatalf("stored files = %d, want 0", files)
	}
}

func TestCreateReplaysTheFinalizedUpload(t *testing.T) {
	f := newFixture(t)
	run := f.claimTask(t)

	request := artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", MediaType: "text/plain",
		Content: bytes.NewReader([]byte("hello")), RequestKey: "upload-1",
	}
	first := f.upload(t, request)

	// The retry of the public one-shot operation after the lost response
	// returns the same finalized answer instead of a second artifact.
	request.Content = bytes.NewReader([]byte("hello"))
	replay := f.upload(t, request)

	if replay.ID != first.ID {
		t.Fatalf("replayed artifact = %s, want %s", replay.ID, first.ID)
	}
	if replay.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", replay.State)
	}
	if !sameJSON(t, first, replay) {
		t.Fatalf("replayed JSON differs: %+v != %+v", replay, first)
	}

	if rows := f.artifactRows(t, run.ID); rows != 1 {
		t.Fatalf("artifacts = %d, want 1", rows)
	}
	if files := f.storedFiles(t); files != 1 {
		t.Fatalf("stored files = %d, want 1", files)
	}
	if events := f.eventRows(t, run.ID, "artifact.staged"); events != 1 {
		t.Fatalf("staged events = %d, want 1", events)
	}
	if events := f.eventRows(t, run.ID, "artifact.finalized"); events != 1 {
		t.Fatalf("finalized events = %d, want 1", events)
	}
}

func TestCreateRejectsAReplayWithAnotherPayload(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	first := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	_, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("another content")),
		RequestKey: "upload-1",
	})
	if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
	}

	if rows := f.artifactRows(t, run.ID); rows != 1 {
		t.Fatalf("artifacts = %d, want 1", rows)
	}
	if files := f.storedFiles(t); files != 1 {
		t.Fatalf("stored files = %d, want 1", files)
	}
	if meta, err := f.service.Metadata(ctx, f.principal, first.ID); err != nil || meta.Size != 5 {
		t.Fatalf("the first artifact changed: %+v, %v", meta, err)
	}
}

func TestCreateRejectsAReplayForAnotherRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	firstRun := f.claimTask(t)
	otherRun := f.claimTask(t)

	f.upload(t, artifacts.CreateRequest{
		RunID: firstRun.ID, FencingToken: firstRun.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	_, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: otherRun.ID, FencingToken: otherRun.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})
	if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
	}
	if rows := f.artifactRows(t, otherRun.ID); rows != 0 {
		t.Fatalf("artifacts of the other run = %d, want 0", rows)
	}
}

func TestConcurrentCreatesWithOneKeyCreateOneArtifact(t *testing.T) {
	f := newFixture(t)
	run := f.claimTask(t)

	const workers = 8
	var wg sync.WaitGroup
	ids := make([]domain.ArtifactID, workers)
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			artifact, err := f.service.Create(context.Background(), f.principal,
				artifacts.CreateRequest{
					RunID: run.ID, FencingToken: run.FencingToken,
					Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
					RequestKey: "upload-1",
				})
			ids[i], errs[i] = artifact.ID, err
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("Create %d: %v", i, err)
		}
		if ids[i] != ids[0] {
			t.Fatalf("artifact %d = %s, want %s", i, ids[i], ids[0])
		}
	}

	if rows := f.artifactRows(t, run.ID); rows != 1 {
		t.Fatalf("artifacts = %d, want 1", rows)
	}
	if files := f.storedFiles(t); files != 1 {
		t.Fatalf("stored files = %d, want 1", files)
	}
	if events := f.eventRows(t, run.ID, "artifact.staged"); events != 1 {
		t.Fatalf("staged events = %d, want 1", events)
	}
}

func TestConcurrentUploadsWithOneKeyCreateOneFinalizedArtifact(t *testing.T) {
	f := newFixture(t)
	run := f.claimTask(t)

	const workers = 8
	var wg sync.WaitGroup
	results := make([]domain.Artifact, workers)
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := context.Background()
			artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
				RunID: run.ID, FencingToken: run.FencingToken,
				Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
				RequestKey: "upload-1",
			})
			if err != nil {
				errs[i] = err
				return
			}
			results[i], errs[i] = f.service.Finalize(ctx, f.principal,
				artifacts.FinalizeRequest{
					ArtifactID: artifact.ID,
					SHA256:     artifact.SHA256,
				})
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("upload %d: %v", i, err)
		}
		if results[i].ID != results[0].ID {
			t.Fatalf("artifact %d = %s, want %s", i, results[i].ID, results[0].ID)
		}
		if results[i].State != domain.ArtifactStateFinalized {
			t.Fatalf("state %d = %q, want finalized", i, results[i].State)
		}
	}

	if rows := f.artifactRows(t, run.ID); rows != 1 {
		t.Fatalf("artifacts = %d, want 1", rows)
	}
	if files := f.storedFiles(t); files != 1 {
		t.Fatalf("stored files = %d, want 1", files)
	}
	if events := f.eventRows(t, run.ID, "artifact.finalized"); events != 1 {
		t.Fatalf("finalized events = %d, want 1", events)
	}
}

func TestCreateReplaysWithANewServiceInstance(t *testing.T) {
	f := newFixture(t)
	run := f.claimTask(t)

	first := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	// A restarted service replays the stored response from PostgreSQL.
	restarted := artifacts.NewService(f.harness.Pool, f.storage)
	replayed, err := restarted.Create(context.Background(), f.principal,
		artifacts.CreateRequest{
			RunID: run.ID, FencingToken: run.FencingToken,
			Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
			RequestKey: "upload-1",
		})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if replayed.ID != first.ID || !sameJSON(t, first, replayed) {
		t.Fatalf("replayed artifact = %+v, want %+v", replayed, first)
	}
}

func TestCreateReplaysAfterTheRunIsTerminal(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	first := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET status = 'succeeded', finished_at = now() WHERE id = $1`,
		run.ID); err != nil {
		t.Fatalf("finish the run: %v", err)
	}

	// The run is no longer active, but the stored response stays available.
	replay := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})
	if replay.ID != first.ID || !sameJSON(t, first, replay) {
		t.Fatalf("replayed artifact = %+v, want %+v", replay, first)
	}
	if rows := f.artifactRows(t, run.ID); rows != 1 {
		t.Fatalf("artifacts = %d, want 1", rows)
	}
}

func TestCreateReplaysAfterTakeover(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	first := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	// The run expired and another agent took the task over.
	var taker domain.AgentID
	if err := f.harness.Pool.QueryRow(ctx,
		`INSERT INTO agents (project_id, name, scopes, token_hash)
		 VALUES ($1, 'taker', '{tasks_execute}', 'taker-token-hash')
		 RETURNING id`, f.principal.ProjectID).Scan(&taker); err != nil {
		t.Fatalf("create the taking agent: %v", err)
	}
	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET status = 'expired', agent_id = $2, finished_at = now()
		 WHERE id = $1`, run.ID, taker); err != nil {
		t.Fatalf("take the run over: %v", err)
	}

	// The exact replay of the original request is still served, and the
	// ownership checks of the new run do not turn it into forbidden.
	replay := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})
	if replay.ID != first.ID || !sameJSON(t, first, replay) {
		t.Fatalf("replayed artifact = %+v, want %+v", replay, first)
	}
	if rows := f.artifactRows(t, run.ID); rows != 1 {
		t.Fatalf("artifacts = %d, want 1", rows)
	}
}

func TestCreateUsesTheToolNameInTheMCPFingerprint(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	first := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken, Small: true,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1", Transport: artifacts.TransportMCP,
	})

	// The same key from another transport is another request identity.
	_, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1", Transport: artifacts.TransportREST,
	})
	if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
	}

	// The MCP repeat replays the stored artifact.
	replay := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken, Small: true,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1", Transport: artifacts.TransportMCP,
	})
	if replay.ID != first.ID || !sameJSON(t, first, replay) {
		t.Fatalf("replayed artifact = %+v, want %+v", replay, first)
	}
}

func TestFinalizeRejectsAFinalizedArtifactOfAnotherProject(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	artifact := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	store := pgauth.NewStore(f.harness.Pool)
	project, err := store.CreateProject(ctx, "beta")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	stranger := newAgent(t, f, project.ID, "stranger", "stranger-token-hash")

	// Neither the keyless replay nor the key of the owning upload opens the
	// metadata of another project. The reported checksum is wrong on
	// purpose: the authorization must answer before it is compared.
	for _, key := range []domain.RequestKey{"", "upload-1"} {
		_, err := f.service.Finalize(ctx, stranger, artifacts.FinalizeRequest{
			ArtifactID: artifact.ID, SHA256: "0000", RequestKey: key,
		})
		if domain.CodeOf(err) != domain.CodeProjectForbidden {
			t.Fatalf("key %q: code = %q, want project_forbidden", key, domain.CodeOf(err))
		}
	}
}

func TestFinalizeRejectsAFinalizedArtifactOfAnotherAgent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	artifact := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	other := newAgent(t, f, f.principal.ProjectID, "other", "other-token-hash")

	// The other agent of the same project knows the artifact identifier and
	// the request key of the upload, and still gets no metadata.
	for _, key := range []domain.RequestKey{"", "upload-1"} {
		_, err := f.service.Finalize(ctx, other, artifacts.FinalizeRequest{
			ArtifactID: artifact.ID, RequestKey: key,
		})
		if domain.CodeOf(err) != domain.CodeForbidden {
			t.Fatalf("key %q: code = %q, want forbidden", key, domain.CodeOf(err))
		}
	}

	// The owner itself cannot use a key that did not create the artifact.
	_, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID, RequestKey: "another-upload",
	})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}

func TestFinalizeReplaysAFinalizedArtifactWithTheOwnerKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	finalized := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	replayed, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: finalized.ID, SHA256: finalized.SHA256,
		RequestKey: "upload-1",
	})
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if replayed != finalized {
		t.Fatalf("replayed artifact = %+v, want %+v", replayed, finalized)
	}
}

func TestFinalizeRejectsAKeylessReplayAfterTakeover(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	finalized := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	taker := newAgent(t, f, f.principal.ProjectID, "taker", "taker-token-hash")
	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET status = 'expired', agent_id = $2, finished_at = now()
		 WHERE id = $1`, run.ID, taker.AgentID); err != nil {
		t.Fatalf("take the run over: %v", err)
	}

	// Without the request key the replay relies on the current owner of the
	// run, and the run now belongs to another agent.
	_, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: finalized.ID,
	})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}

	// The explicit key of the original upload still identifies the author.
	replayed, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: finalized.ID, RequestKey: "upload-1",
	})
	if err != nil {
		t.Fatalf("Finalize with the owner key: %v", err)
	}
	if replayed != finalized {
		t.Fatalf("replayed artifact = %+v, want %+v", replayed, finalized)
	}
}

func TestCreateRejectsAnUnknownTransport(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	_, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1", Transport: artifacts.Transport("grpc"),
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
	if rows := f.artifactRows(t, run.ID); rows != 0 {
		t.Fatalf("artifacts = %d, want 0", rows)
	}
}

// TestCreateRemovesTheStagedContentOnEveryRefusal checks that a refused
// upload leaves nothing in the temporary directory.
func TestCreateRemovesTheStagedContentOnEveryRefusal(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)

	assertNoTemporaryContent := func(step string) {
		t.Helper()
		entries, err := os.ReadDir(tmp)
		if err != nil {
			t.Fatalf("%s: read TMPDIR: %v", step, err)
		}
		if len(entries) != 0 {
			t.Fatalf("%s: TMPDIR entries = %d, want 0", step, len(entries))
		}
	}

	// The oversized content is refused by the staging step itself.
	large := bytes.Repeat([]byte("a"), int(artifacts.MaxSmallArtifactBytes)+1)
	_, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "big.bin", Content: bytes.NewReader(large), Small: true,
		RequestKey: "big-1",
	})
	if domain.CodeOf(err) != domain.CodeArtifactTooLarge {
		t.Fatalf("code = %q, want artifact_too_large", domain.CodeOf(err))
	}
	assertNoTemporaryContent("oversized")

	// The run does not exist.
	_, err = f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: domain.NewRunID(), Name: "log.txt",
		Content: bytes.NewReader([]byte("hello")), RequestKey: "missing-run-1",
	})
	if domain.CodeOf(err) != domain.CodeNotFound {
		t.Fatalf("code = %q, want not_found", domain.CodeOf(err))
	}
	assertNoTemporaryContent("missing run")

	// The request key was already used with another payload.
	f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})
	_, err = f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("another content")),
		RequestKey: "upload-1",
	})
	if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
	}
	assertNoTemporaryContent("conflict")
}

// TestConcurrentUploadsWithASmallPoolDoNotBlock reproduces the pool deadlock
// of an upload that reads the run, the quota or the project through the pool
// while its reservation transaction holds one connection.
//
// Every upload must use a single connection, so a pool of a few connections
// serves more concurrent uploads than its size.
func TestConcurrentUploadsWithASmallPoolDoNotBlock(t *testing.T) {
	f := newFixtureWithConns(t, 3)
	run := f.claimTask(t)

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const workers = 6
	var wg sync.WaitGroup
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := domain.RequestKey(fmt.Sprintf("upload-%d", i))
			artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
				RunID: run.ID, FencingToken: run.FencingToken,
				Name:       fmt.Sprintf("log-%d.txt", i),
				Content:    bytes.NewReader([]byte("hello")),
				RequestKey: key,
			})
			if err != nil {
				errs[i] = err
				return
			}
			_, errs[i] = f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
				ArtifactID: artifact.ID, SHA256: artifact.SHA256, RequestKey: key,
			})
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("upload %d: %v", i, err)
		}
	}
	if rows := f.artifactRows(t, run.ID); rows != workers {
		t.Fatalf("artifacts = %d, want %d", rows, workers)
	}
	if files := f.storedFiles(t); files != workers {
		t.Fatalf("stored files = %d, want %d", files, workers)
	}
}

// TestConcurrentReplaysWithASmallPoolDoNotBlock runs the retry path of a
// single request key on a pool that cannot give a second connection to a
// held transaction.
//
// Every replay reads the current row inside its reservation transaction: a
// pool read there would need a second connection and MaxConns concurrent
// retries would lock the pool up (SPEC §19 IDEM-003).
func TestConcurrentReplaysWithASmallPoolDoNotBlock(t *testing.T) {
	f := newFixtureWithConns(t, 3)
	run := f.claimTask(t)

	first := f.upload(t, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: "upload-1",
	})

	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	const workers = 6
	var wg sync.WaitGroup
	ids := make([]domain.ArtifactID, workers)
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
				RunID: run.ID, FencingToken: run.FencingToken,
				Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
				RequestKey: "upload-1",
			})
			ids[i], errs[i] = artifact.ID, err
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("replay %d: %v", i, err)
		}
		if ids[i] != first.ID {
			t.Fatalf("artifact %d = %s, want %s", i, ids[i], first.ID)
		}
	}
	if rows := f.artifactRows(t, run.ID); rows != 1 {
		t.Fatalf("artifacts = %d, want 1", rows)
	}
}

func TestCreateBoundsTheRequestKeyLength(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	long := strings.Repeat("k", artifacts.MaxRequestKeyBytes+1)
	_, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: domain.RequestKey(long),
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
	if rows := f.artifactRows(t, run.ID); rows != 0 {
		t.Fatalf("artifacts = %d, want 0", rows)
	}
	if files := f.storedFiles(t); files != 0 {
		t.Fatalf("stored files = %d, want 0", files)
	}

	// The key on the boundary itself is accepted.
	edge := strings.Repeat("k", artifacts.MaxRequestKeyBytes)
	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: domain.RequestKey(edge),
	})
	if err != nil {
		t.Fatalf("Create with the boundary key: %v", err)
	}
	if artifact.ID == "" {
		t.Fatal("the boundary key must create an artifact")
	}
}

// TestCreateNormalizesTheRequestKey checks the one rule of the service: a key
// is stored without leading and trailing whitespace, so a replay with the
// original key finds the record the upload stored.
func TestCreateNormalizesTheRequestKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	run := f.claimTask(t)

	const raw = "  upload-1 \t"
	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: domain.RequestKey(raw),
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// The retry of the upload with the untrimmed key replays the artifact.
	replay, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", Content: bytes.NewReader([]byte("hello")),
		RequestKey: domain.RequestKey(raw),
	})
	if err != nil {
		t.Fatalf("replayed Create: %v", err)
	}
	if replay.ID != artifact.ID {
		t.Fatalf("replayed artifact = %s, want %s", replay.ID, artifact.ID)
	}

	// The finalization of the same upload uses the same normalization, so
	// the idempotency record is found and the artifact is published.
	finalized, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID, SHA256: artifact.SHA256,
		RequestKey: domain.RequestKey(raw),
	})
	if err != nil {
		t.Fatalf("Finalize with the original key: %v", err)
	}
	if finalized.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", finalized.State)
	}

	// The replay of the finalization proves that the stored record of the
	// untrimmed key is found by the trimmed lookup of the service.
	replayed, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID, SHA256: artifact.SHA256,
		RequestKey: domain.RequestKey(raw),
	})
	if err != nil {
		t.Fatalf("replayed Finalize with the original key: %v", err)
	}
	if replayed.ID != artifact.ID || replayed != finalized {
		t.Fatalf("replayed artifact = %+v, want %+v", replayed, finalized)
	}

	if rows := f.artifactRows(t, run.ID); rows != 1 {
		t.Fatalf("artifacts = %d, want 1", rows)
	}
}
