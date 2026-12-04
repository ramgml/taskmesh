//go:build integration

package maintenance

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// fixture is an isolated deployment: a database schema and an artifact root.
type fixture struct {
	t         *testing.T
	h         *testkit.Harness
	root      string
	storage   *artifacts.LocalStorage
	artifacts *artifacts.Service
	tasks     *tasks.Service
	claims    *claim.Service
	principal *auth.Principal
	// sequence numbers the staged uploads of the fixture: every call of
	// stage is a separate logical upload and needs its own request key.
	sequence int
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	now := time.Now().UTC().Truncate(time.Second)
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
		FrozenTime: &now,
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
		t:         t,
		h:         h,
		root:      root,
		storage:   storage,
		artifacts: artifacts.NewService(h.Pool, storage),
		tasks:     tasks.NewService(h.Pool),
		claims:    claim.NewService(h.Pool),
		principal: &auth.Principal{
			AgentID:   agent.ID,
			ProjectID: project.ID,
			Name:      agent.Name,
			Scopes:    agent.Scopes,
		},
	}
}

// newRun creates a task and claims it.
func (f *fixture) newRun() domain.Run {
	f.t.Helper()
	ctx := context.Background()
	task, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{Title: "work"})
	if err != nil {
		f.t.Fatalf("Create task: %v", err)
	}
	result, err := f.claims.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		f.t.Fatalf("Claim: %v", err)
	}
	return *result.Run
}

// stage stores an artifact of an active run.
func (f *fixture) stage(run domain.Run, name string) domain.Artifact {
	f.t.Helper()
	f.sequence++
	artifact, err := f.artifacts.Create(context.Background(), f.principal,
		artifacts.CreateRequest{
			RunID:        run.ID,
			FencingToken: run.FencingToken,
			Name:         name,
			MediaType:    "text/plain",
			Content:      bytes.NewReader([]byte("content of " + name)),
			RequestKey:   domain.RequestKey(fmt.Sprintf("stage-%d", f.sequence)),
		})
	if err != nil {
		f.t.Fatalf("Create artifact %s: %v", name, err)
	}
	return artifact
}

// finish closes the run and moves the task to the given status.
func (f *fixture) finish(run domain.Run, taskStatus domain.TaskStatus) {
	f.t.Helper()
	f.exec(`UPDATE task_runs SET status = 'succeeded', finished_at = now()
		WHERE id = $1`, run.ID)
	f.exec(`UPDATE tasks SET status = $2, current_run_id = NULL WHERE id = $1`,
		run.TaskID, taskStatus)
}

// expire makes the artifact older than the retention.
func (f *fixture) expire(artifactID domain.ArtifactID, age time.Duration) {
	f.t.Helper()
	f.exec(`UPDATE artifacts SET created_at = now() - make_interval(secs => $2)
		WHERE id = $1`, artifactID, age.Seconds())
}

// expireLease moves the lease of the run into the past without a takeover.
func (f *fixture) expireLease(runID domain.RunID) {
	f.t.Helper()
	f.exec(`UPDATE task_runs SET lease_expires_at = now() - interval '1 hour'
		WHERE id = $1`, runID)
}

func (f *fixture) exec(query string, args ...any) {
	f.t.Helper()
	if _, err := f.h.Pool.Exec(context.Background(), query, args...); err != nil {
		f.t.Fatalf("exec %q: %v", query, err)
	}
}

// path returns the content path of an artifact.
func (f *fixture) path(runID domain.RunID, artifactID domain.ArtifactID) string {
	return filepath.Join(f.root, string(runID), string(artifactID))
}

// storedPath returns the storage path recorded in the database.
func (f *fixture) storedPath(artifactID domain.ArtifactID) *string {
	f.t.Helper()
	var path *string
	if err := f.h.QueryRow(`SELECT storage_path FROM artifacts WHERE id = $1`,
		artifactID).Scan(&path); err != nil {
		f.t.Fatalf("read storage_path: %v", err)
	}
	return path
}

func (f *fixture) artifactExists(artifactID domain.ArtifactID) bool {
	f.t.Helper()
	var exists bool
	if err := f.h.QueryRow(`SELECT EXISTS (SELECT 1 FROM artifacts WHERE id = $1)`,
		artifactID).Scan(&exists); err != nil {
		f.t.Fatalf("check artifact: %v", err)
	}
	return exists
}

func (f *fixture) fileExists(path string) bool {
	f.t.Helper()
	_, err := os.Lstat(path)
	if errors.Is(err, os.ErrNotExist) {
		return false
	}
	if err != nil {
		f.t.Fatalf("lstat %s: %v", path, err)
	}
	return true
}

func (f *fixture) eventCount() int {
	f.t.Helper()
	var count int
	if err := f.h.QueryRow(`SELECT count(*) FROM task_events`).Scan(&count); err != nil {
		f.t.Fatalf("count events: %v", err)
	}
	return count
}

// maintenance creates the service under test.
func (f *fixture) maintenance(cfg Config) *Service {
	f.t.Helper()
	if cfg.Root == "" {
		cfg.Root = f.root
	}
	if cfg.TTL == 0 {
		cfg.TTL = 24 * time.Hour
	}
	if cfg.BatchSize == 0 {
		cfg.BatchSize = DefaultBatchSize
	}
	service, err := New(f.h.Pool, cfg)
	if err != nil {
		f.t.Fatalf("New: %v", err)
	}
	return service
}

func TestExpiredStagedArtifactOfTerminalRunIsRemoved(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)
	events := f.eventCount()

	stats, err := f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Deleted != 1 || stats.ContentRemoved != 1 {
		t.Fatalf("stats = %+v, want one deleted artifact with content", stats)
	}
	if f.artifactExists(artifact.ID) {
		t.Fatal("the metadata must be removed")
	}
	if f.fileExists(f.path(run.ID, artifact.ID)) {
		t.Fatal("the content must be removed")
	}
	if after := f.eventCount(); after != events {
		t.Fatalf("the cleanup wrote events: %d -> %d", events, after)
	}
}

func TestFreshStagedArtifactIsKept(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusDone)

	stats, err := f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Deleted != 0 || stats.Skipped != 0 {
		t.Fatalf("stats = %+v, want no candidate", stats)
	}
	if !f.artifactExists(artifact.ID) || !f.fileExists(f.path(run.ID, artifact.ID)) {
		t.Fatal("a fresh staged artifact must be kept")
	}
}

func TestFinalizedArtifactIsKept(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	if _, err := f.artifacts.Finalize(context.Background(), f.principal,
		artifacts.FinalizeRequest{ArtifactID: artifact.ID}); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)

	if _, err := f.maintenance(Config{}).Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !f.artifactExists(artifact.ID) || !f.fileExists(f.path(run.ID, artifact.ID)) {
		t.Fatal("a finalized artifact must never be removed")
	}
}

func TestActiveRunArtifactIsKeptAfterLeaseExpiry(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	// The artifact is old and the lease expired, but the run is active: a
	// takeover may still finish the operation.
	f.expire(artifact.ID, 25*time.Hour)
	f.expireLease(run.ID)

	stats, err := f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Deleted != 0 {
		t.Fatalf("stats = %+v, an active run must be preserved", stats)
	}
	if !f.artifactExists(artifact.ID) || !f.fileExists(f.path(run.ID, artifact.ID)) {
		t.Fatal("an artifact of an active run must be kept")
	}
}

func TestReviewTaskArtifactIsKept(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusReview)
	f.expire(artifact.ID, 25*time.Hour)

	if _, err := f.maintenance(Config{}).Run(context.Background()); err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !f.artifactExists(artifact.ID) || !f.fileExists(f.path(run.ID, artifact.ID)) {
		t.Fatal("an artifact of a task in review must be kept")
	}
}

func TestArtifactReferencedByGitResultIsKept(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "bundle.bundle")
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)

	f.exec(`INSERT INTO project_git_profiles
		(project_id, name, source_remote, result_remote, target_branch)
		SELECT project_id, 'result', 'source', 'result', 'main'
		FROM tasks WHERE id = $1`, run.TaskID)
	f.exec(`INSERT INTO run_git_results
		(run_id, git_profile_id, delivery, base_commit, head_commit,
		 result_ref, target_branch, bundle_artifact_id)
		SELECT $1, id, 'bundle', 'a', 'b', 'refs/heads/result', 'main', $2
		FROM project_git_profiles WHERE name = 'result'`, run.ID, artifact.ID)

	stats, err := f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Deleted != 0 {
		t.Fatalf("stats = %+v, a referenced artifact must be kept", stats)
	}
	if !f.artifactExists(artifact.ID) || !f.fileExists(f.path(run.ID, artifact.ID)) {
		t.Fatal("an artifact referenced by a Git result must be kept")
	}
}

func TestRepeatedRunIsIdempotent(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)
	events := f.eventCount()

	service := f.maintenance(Config{})
	if _, err := service.Run(context.Background()); err != nil {
		t.Fatalf("first Run: %v", err)
	}
	stats, err := service.Run(context.Background())
	if err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if stats.Deleted != 0 || stats.ContentRemoved != 0 {
		t.Fatalf("stats = %+v, the second run must find nothing", stats)
	}
	if after := f.eventCount(); after != events {
		t.Fatalf("the cleanup wrote events: %d -> %d", events, after)
	}
}

func TestParallelRunsDoNotConflict(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	const count = 6
	for i := 0; i < count; i++ {
		artifact := f.stage(run, "log-"+string(rune('a'+i))+".txt")
		f.expire(artifact.ID, 25*time.Hour)
	}
	f.finish(run, domain.TaskStatusDone)

	services := []*Service{f.maintenance(Config{}), f.maintenance(Config{})}
	results := make([]Stats, len(services))
	errs := make([]error, len(services))
	var wg sync.WaitGroup
	for i, service := range services {
		wg.Add(1)
		go func(index int, service *Service) {
			defer wg.Done()
			results[index], errs[index] = service.Run(context.Background())
		}(i, service)
	}
	wg.Wait()

	total := 0
	for i := range services {
		if errs[i] != nil {
			t.Fatalf("parallel run %d: %v", i, errs[i])
		}
		total += results[i].Deleted
	}
	if total != count {
		t.Fatalf("deleted %d artifacts, want %d", total, count)
	}
	var left int
	if err := f.h.QueryRow(`SELECT count(*) FROM artifacts WHERE run_id = $1`,
		run.ID).Scan(&left); err != nil {
		t.Fatalf("count artifacts: %v", err)
	}
	if left != 0 {
		t.Fatalf("%d artifacts are left", left)
	}
}

func TestContentRemovalFailureLeavesAnOrphan(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)

	// The orphan pass must be old enough to pick the content up later.
	path := f.path(run.ID, artifact.ID)
	old := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(path, old, old); err != nil {
		t.Fatalf("Chtimes: %v", err)
	}

	failing := f.maintenance(Config{})
	failing.removeFile = func(string) error { return errors.New("injected failure") }
	stats, err := failing.Run(context.Background())
	if err == nil {
		t.Fatal("the injected failure must be reported")
	}
	if stats.Deleted != 1 {
		t.Fatalf("stats = %+v, the metadata must be removed first", stats)
	}
	if f.artifactExists(artifact.ID) {
		t.Fatal("the metadata must be removed before the content")
	}
	if !f.fileExists(path) {
		t.Fatal("the content must survive the failure")
	}

	// The next run removes the orphan: the protocol is self healing.
	stats, err = f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("recovery run: %v", err)
	}
	if stats.OrphansRemoved != 1 {
		t.Fatalf("stats = %+v, the orphan must be removed", stats)
	}
	if f.fileExists(path) {
		t.Fatal("the orphan content must be removed by the next run")
	}
}

func TestMissingContentDoesNotBlockMetadataCleanup(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)

	// A crash after the content removal and before the metadata deletion.
	if err := f.storage.Remove(context.Background(),
		f.path(run.ID, artifact.ID)); err != nil {
		t.Fatalf("Remove: %v", err)
	}

	stats, err := f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Deleted != 1 || stats.ContentRemoved != 0 {
		t.Fatalf("stats = %+v", stats)
	}
	if f.artifactExists(artifact.ID) {
		t.Fatal("the metadata of an artifact without content must be removed")
	}
}

func TestSymlinkedContentIsSkipped(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)

	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("do not touch"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	path := f.path(run.ID, artifact.ID)
	if err := os.Remove(path); err != nil {
		t.Fatalf("Remove: %v", err)
	}
	if err := os.Symlink(outside, path); err != nil {
		t.Fatalf("Symlink: %v", err)
	}

	stats, err := f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Skipped != 1 || stats.Deleted != 0 {
		t.Fatalf("stats = %+v, the symlink must be skipped", stats)
	}
	if !f.artifactExists(artifact.ID) {
		t.Fatal("the metadata of a symlinked artifact must be kept")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("the symlink target must be untouched: %v", err)
	}
}

func TestUnexpectedStoragePathIsSkipped(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)

	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("do not touch"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	f.exec(`UPDATE artifacts SET storage_path = $2 WHERE id = $1`,
		artifact.ID, outside)

	stats, err := f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Skipped != 1 || stats.Deleted != 0 {
		t.Fatalf("stats = %+v, an unknown storage path must be skipped", stats)
	}
	if !f.artifactExists(artifact.ID) {
		t.Fatal("the metadata with an unknown path must be kept")
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("the outside file must be untouched: %v", err)
	}
}

func TestOrphanUploadAndContentAreRemoved(t *testing.T) {
	f := newFixture(t)
	runID := uuid.NewString()
	directory := filepath.Join(f.root, runID)
	if err := os.MkdirAll(directory, 0o750); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	upload := filepath.Join(directory, ".upload-123")
	if err := os.WriteFile(upload, []byte("temp"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	orphan := filepath.Join(directory, uuid.NewString())
	if err := os.WriteFile(orphan, []byte("orphan"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	fresh := filepath.Join(directory, ".upload-fresh")
	if err := os.WriteFile(fresh, []byte("fresh"), 0o600); err != nil {
		t.Fatalf("WriteFile: %v", err)
	}
	old := time.Now().Add(-48 * time.Hour)
	for _, path := range []string{upload, orphan} {
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatalf("Chtimes: %v", err)
		}
	}

	stats, err := f.maintenance(Config{}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.OrphansRemoved != 2 {
		t.Fatalf("stats = %+v, want two orphans", stats)
	}
	if f.fileExists(upload) || f.fileExists(orphan) {
		t.Fatal("the old orphan content must be removed")
	}
	if !f.fileExists(fresh) {
		t.Fatal("a fresh temporary file must be kept")
	}
}

func TestBatchLimit(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	var ids []domain.ArtifactID
	for i := 0; i < 3; i++ {
		artifact := f.stage(run, "log-"+string(rune('a'+i))+".txt")
		f.expire(artifact.ID, 25*time.Hour)
		ids = append(ids, artifact.ID)
	}
	f.finish(run, domain.TaskStatusDone)

	stats, err := f.maintenance(Config{BatchSize: 2}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if stats.Deleted != 2 {
		t.Fatalf("stats = %+v, the batch limit must bound the run", stats)
	}
	stats, err = f.maintenance(Config{BatchSize: 2}).Run(context.Background())
	if err != nil {
		t.Fatalf("second Run: %v", err)
	}
	if stats.Deleted != 1 {
		t.Fatalf("stats = %+v, the second run must finish the batch", stats)
	}
}

func TestDryRunChangesNothing(t *testing.T) {
	f := newFixture(t)
	run := f.newRun()
	artifact := f.stage(run, "log.txt")
	f.finish(run, domain.TaskStatusDone)
	f.expire(artifact.ID, 25*time.Hour)

	stats, err := f.maintenance(Config{DryRun: true}).Run(context.Background())
	if err != nil {
		t.Fatalf("Run: %v", err)
	}
	if !stats.DryRun || stats.Deleted != 1 || stats.ContentRemoved != 1 {
		t.Fatalf("stats = %+v, want one planned removal", stats)
	}
	if !f.artifactExists(artifact.ID) || !f.fileExists(f.path(run.ID, artifact.ID)) {
		t.Fatal("a dry run must not change anything")
	}
}
