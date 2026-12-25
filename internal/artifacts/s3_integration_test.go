//go:build integration

package artifacts_test

import (
	"bytes"
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/domain"
)

func (f *fixture) s3Service(t *testing.T, fake *fakeS3) *artifacts.Service {
	t.Helper()
	return artifacts.NewService(
		f.harness.Pool,
		fake.storage(t),
		artifacts.WithStorage(artifacts.BackendFilesystem, f.storage),
	)
}

func TestS3ServiceLifecycle(t *testing.T) {
	f := newFixture(t)
	fake := newFakeS3(t)
	service := f.s3Service(t, fake)
	ctx := context.Background()
	run := f.claimTask(t)

	artifact, err := service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", MediaType: "text/plain",
		Content: bytes.NewReader([]byte("hello s3")), RequestKey: "s3-life-1",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	var backend, ref string
	err = f.harness.Pool.QueryRow(ctx,
		`SELECT storage_backend, storage_path FROM artifacts WHERE id = $1`,
		artifact.ID).Scan(&backend, &ref)
	if err != nil {
		t.Fatalf("read row: %v", err)
	}
	if backend != "s3" {
		t.Fatalf("storage_backend = %q, want s3", backend)
	}
	wantKey, _ := artifacts.S3KeyForArtifact(artifact.ID)
	if ref != wantKey {
		t.Fatalf("storage_path = %q, want object key %q", ref, wantKey)
	}
	if _, ok := fake.get(ref); !ok {
		t.Fatal("object must exist in the bucket while staged")
	}

	// A staged object is not visible through Get.
	if _, _, err := service.Get(ctx, f.principal, artifact.ID); err == nil {
		t.Fatal("Get of a staged artifact must fail")
	}

	finalized, err := service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID, SHA256: artifact.SHA256,
	})
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if finalized.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q", finalized.State)
	}

	_, content, err := service.Get(ctx, f.principal, artifact.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	data, _ := io.ReadAll(content)
	_ = content.Close()
	if string(data) != "hello s3" {
		t.Fatalf("content = %q", data)
	}

	// An idempotent replay returns the same artifact and writes no second
	// object.
	replayed, err := service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "log.txt", MediaType: "text/plain", Content: bytes.NewReader([]byte("hello s3")),
		RequestKey: "s3-life-1",
	})
	if err != nil {
		t.Fatalf("replay Create: %v", err)
	}
	if replayed.ID != artifact.ID {
		t.Fatalf("replayed id = %s, want %s", replayed.ID, artifact.ID)
	}
	if replayed.State != domain.ArtifactStateFinalized {
		t.Fatalf("replayed state = %q", replayed.State)
	}
	if got := fake.objectCount(); got != 1 {
		t.Fatalf("objects in bucket = %d, want 1", got)
	}
}

func TestMigrateFilesystemToS3AndRollback(t *testing.T) {
	f := newFixture(t)
	fake := newFakeS3(t)
	ctx := context.Background()
	run := f.claimTask(t)

	// One finalized and one staged artifact on the filesystem backend.
	finalizedArtifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "done.txt", Content: bytes.NewReader([]byte("finished")),
		RequestKey: "mig-1",
	})
	if err != nil {
		t.Fatalf("Create done: %v", err)
	}
	if _, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: finalizedArtifact.ID, SHA256: finalizedArtifact.SHA256,
	}); err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	stagedArtifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "pending.txt", Content: bytes.NewReader([]byte("staged bytes")),
		RequestKey: "mig-2",
	})
	if err != nil {
		t.Fatalf("Create pending: %v", err)
	}

	s3Storage := fake.storage(t)
	var manifest strings.Builder
	stats, err := artifacts.MigrateArtifacts(ctx, f.harness.Pool, f.storage, s3Storage,
		artifacts.MigrationOptions{
			FromBackend: artifacts.BackendFilesystem,
			ToBackend:   artifacts.BackendS3,
			Manifest:    &manifest,
		})
	if err != nil {
		t.Fatalf("MigrateArtifacts: %v", err)
	}
	if stats.Copied != 2 || stats.Failed != 0 {
		t.Fatalf("stats = %+v, want 2 copied", stats)
	}
	if got := fake.objectCount(); got != 2 {
		t.Fatalf("objects in bucket = %d, want 2", got)
	}
	if !strings.Contains(manifest.String(), `"result":"copied"`) {
		t.Fatalf("manifest = %s", manifest.String())
	}
	if strings.Contains(manifest.String(), "finished") ||
		strings.Contains(manifest.String(), "staged bytes") {
		t.Fatal("manifest must not contain content")
	}
	assertBackend(t, f, finalizedArtifact.ID, "s3")
	assertBackend(t, f, stagedArtifact.ID, "s3")

	// Reads route by the row backend: a service with both storages serves
	// the migrated finalized artifact from S3.
	mixed := f.s3Service(t, fake)
	_, content, err := mixed.Get(ctx, f.principal, finalizedArtifact.ID)
	if err != nil {
		t.Fatalf("Get migrated: %v", err)
	}
	data, _ := io.ReadAll(content)
	_ = content.Close()
	if string(data) != "finished" {
		t.Fatalf("migrated content = %q", data)
	}

	// Crash between Put and the conditional update: the row still points
	// at the filesystem, the verified S3 object already exists. The rerun
	// reuses it instead of copying again.
	oldRef := filepath.Join(f.root, string(run.ID), string(stagedArtifact.ID))
	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE artifacts SET storage_path = $1, storage_backend = 'filesystem'
		 WHERE id = $2`, oldRef, stagedArtifact.ID); err != nil {
		t.Fatalf("rewind row: %v", err)
	}
	stats, err = artifacts.MigrateArtifacts(ctx, f.harness.Pool, f.storage, s3Storage,
		artifacts.MigrationOptions{
			FromBackend: artifacts.BackendFilesystem,
			ToBackend:   artifacts.BackendS3,
		})
	if err != nil {
		t.Fatalf("MigrateArtifacts rerun: %v", err)
	}
	if stats.Reused != 1 || stats.Copied != 0 {
		t.Fatalf("rerun stats = %+v, want 1 reused", stats)
	}
	assertBackend(t, f, stagedArtifact.ID, "s3")

	// Rollback is the reverse migration; the source objects stay until the
	// operator deletes them after the rollback window. The local file of
	// the finalized artifact is deleted first, so its rollback must copy
	// from S3, while the staged artifact's local file survived and is
	// reused after verification.
	if err := removeFile(filepath.Join(f.root, string(run.ID), string(finalizedArtifact.ID))); err != nil {
		t.Fatalf("remove local file: %v", err)
	}
	stats, err = artifacts.MigrateArtifacts(ctx, f.harness.Pool, s3Storage, f.storage,
		artifacts.MigrationOptions{
			FromBackend: artifacts.BackendS3,
			ToBackend:   artifacts.BackendFilesystem,
		})
	if err != nil {
		t.Fatalf("rollback migration: %v", err)
	}
	if stats.Copied != 1 || stats.Reused != 1 {
		t.Fatalf("rollback stats = %+v, want 1 copied + 1 reused", stats)
	}
	assertBackend(t, f, finalizedArtifact.ID, "filesystem")
	assertBackend(t, f, stagedArtifact.ID, "filesystem")

	_, content, err = f.service.Get(ctx, f.principal, finalizedArtifact.ID)
	if err != nil {
		t.Fatalf("Get after rollback: %v", err)
	}
	data, _ = io.ReadAll(content)
	_ = content.Close()
	if string(data) != "finished" {
		t.Fatalf("rolled back content = %q", data)
	}
	if got := fake.objectCount(); got != 2 {
		t.Fatalf("rollback must not delete S3 objects, bucket has %d", got)
	}
}

func TestMigrateDryRunChangesNothing(t *testing.T) {
	f := newFixture(t)
	fake := newFakeS3(t)
	ctx := context.Background()
	run := f.claimTask(t)

	artifact, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "dry.txt", Content: bytes.NewReader([]byte("dry content")),
		RequestKey: "mig-dry-1",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	stats, err := artifacts.MigrateArtifacts(ctx, f.harness.Pool, f.storage,
		fake.storage(t), artifacts.MigrationOptions{
			FromBackend: artifacts.BackendFilesystem,
			ToBackend:   artifacts.BackendS3,
			DryRun:      true,
		})
	if err != nil {
		t.Fatalf("dry run: %v", err)
	}
	if stats.Scanned != 1 || stats.Copied != 1 {
		t.Fatalf("dry stats = %+v", stats)
	}
	if got := fake.objectCount(); got != 0 {
		t.Fatalf("dry run wrote %d objects", got)
	}
	assertBackend(t, f, artifact.ID, "filesystem")
}

func removeFile(path string) error { return os.Remove(path) }

func assertBackend(t *testing.T, f *fixture, id domain.ArtifactID, want string) {
	t.Helper()
	var backend string
	if err := f.harness.Pool.QueryRow(context.Background(),
		`SELECT storage_backend FROM artifacts WHERE id = $1`, id).Scan(&backend); err != nil {
		t.Fatalf("read backend of %s: %v", id, err)
	}
	if backend != want {
		t.Fatalf("backend of %s = %q, want %q", id, backend, want)
	}
}

// TestS3PrimaryReadsUnmigratedFilesystemRows covers the mixed period of a
// filesystem -> S3 migration: the running service uses S3 as the primary
// backend for new artifacts while rows not yet migrated still point at the
// filesystem and must remain readable through the same service.
func TestS3PrimaryReadsUnmigratedFilesystemRows(t *testing.T) {
	f := newFixture(t)
	fake := newFakeS3(t)
	ctx := context.Background()
	run := f.claimTask(t)

	legacy, err := f.service.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "legacy.txt", Content: bytes.NewReader([]byte("legacy bytes")),
		RequestKey: "s3-mixed-fs-1",
	})
	if err != nil {
		t.Fatalf("Create legacy: %v", err)
	}
	if _, err := f.service.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: legacy.ID, SHA256: legacy.SHA256,
	}); err != nil {
		t.Fatalf("Finalize legacy: %v", err)
	}
	assertBackend(t, f, legacy.ID, "filesystem")

	mixed := f.s3Service(t, fake)
	_, content, err := mixed.Get(ctx, f.principal, legacy.ID)
	if err != nil {
		t.Fatalf("Get legacy through mixed service: %v", err)
	}
	data, _ := io.ReadAll(content)
	_ = content.Close()
	if string(data) != "legacy bytes" {
		t.Fatalf("legacy content = %q", data)
	}
	if got := fake.objectCount(); got != 0 {
		t.Fatalf("reading a filesystem row must not write S3 objects, got %d", got)
	}

	// New artifacts created by the primary S3 service still go to S3.
	fresh, err := mixed.Create(ctx, f.principal, artifacts.CreateRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Name: "fresh.txt", Content: bytes.NewReader([]byte("fresh s3 bytes")),
		RequestKey: "s3-mixed-new-1",
	})
	if err != nil {
		t.Fatalf("Create fresh: %v", err)
	}
	assertBackend(t, f, fresh.ID, "s3")
	if got := fake.objectCount(); got != 1 {
		t.Fatalf("fresh artifact objects in S3 = %d, want 1", got)
	}
	if _, err := mixed.Finalize(ctx, f.principal, artifacts.FinalizeRequest{
		ArtifactID: fresh.ID, SHA256: fresh.SHA256,
	}); err != nil {
		t.Fatalf("Finalize fresh: %v", err)
	}
	_, content, err = mixed.Get(ctx, f.principal, fresh.ID)
	if err != nil {
		t.Fatalf("Get fresh: %v", err)
	}
	data, _ = io.ReadAll(content)
	_ = content.Close()
	if string(data) != "fresh s3 bytes" {
		t.Fatalf("fresh content = %q", data)
	}
}
