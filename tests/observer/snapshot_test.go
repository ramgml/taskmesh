//go:build integration

package observer_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

func snapshotProjectID(t *testing.T) uuid.UUID {
	t.Helper()
	return uuid.MustParse(fixtureProject)
}

func seedSnapshotTasks(f *observerFixture, t *testing.T) {
	t.Helper()
	base := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	f.h.SeedTask(testkit.TaskSeed{ID: "e0000000-0000-4000-8000-000000000001",
		ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required", UpdatedAt: base})
	f.h.SeedTask(testkit.TaskSeed{ID: "e0000000-0000-4000-8000-000000000002",
		ProjectID: fixtureProject, Status: "failed", UpdatedAt: base.Add(time.Second)})
	f.h.SeedTask(testkit.TaskSeed{ID: "e0000000-0000-4000-8000-000000000003",
		ProjectID: fixtureProject, Status: "done", UpdatedAt: base.Add(2 * time.Second)})
	f.h.SeedTask(testkit.TaskSeed{ID: "e0000000-0000-4000-8000-000000000004",
		ProjectID: fixtureSecondProject, Status: "failed", UpdatedAt: base.Add(3 * time.Second)})
}

func TestSnapshotVersioningAndBinding(t *testing.T) {
	f := newObserverFixture(t)
	seedSnapshotTasks(f, t)
	ctx := context.Background()

	const consumer = "cns_snapshot"
	const otherConsumer = "cns_other"
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumer, ProjectAllowlist: []string{fixtureProject}})
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: otherConsumer, ProjectAllowlist: []string{fixtureProject}})

	materializer := snapshots.New(f.h.Pool, snapshots.Options{TTL: time.Hour, Retention: 4})
	filter := snapshots.Filter{ProjectID: ptr(snapshotProjectID(t)), Limit: 2}
	filterKey, err := filter.Key()
	if err != nil {
		t.Fatalf("filter key: %v", err)
	}

	first, err := materializer.Create(ctx, consumer, filter)
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}
	if first.SnapshotVersion <= 0 {
		t.Fatalf("snapshot version = %d", first.SnapshotVersion)
	}
	if got := snapshotItems(t, f, first.SnapshotVersion); got != 3 {
		t.Fatalf("items = %d, want 3 (the beta task is filtered out)", got)
	}

	second, err := materializer.Create(ctx, consumer, filter)
	if err != nil {
		t.Fatalf("second Create(): %v", err)
	}
	if second.SnapshotVersion <= first.SnapshotVersion {
		t.Fatalf("versions did not advance: %d -> %d", first.SnapshotVersion, second.SnapshotVersion)
	}

	// Keyset pagination over the materialized version.
	var collected []uuid.UUID
	var position *snapshots.Position
	for {
		items, next, err := materializer.Page(ctx, consumer, first.SnapshotVersion, filterKey, position, 2)
		if err != nil {
			t.Fatalf("Page(): %v", err)
		}
		for _, item := range items {
			collected = append(collected, item.TaskID)
		}
		if next == nil {
			break
		}
		position = next
	}
	if len(collected) != 3 {
		t.Fatalf("paged items = %d, want 3", len(collected))
	}
	if collected[0].String() != "e0000000-0000-4000-8000-000000000001" ||
		collected[2].String() != "e0000000-0000-4000-8000-000000000003" {
		t.Fatalf("snapshot order = %v", collected)
	}

	if _, err := materializer.Check(ctx, consumer, first.SnapshotVersion, "deadbeef"); !errors.Is(err, snapshots.ErrFilterMismatch) {
		t.Fatalf("Check() with a wrong filter = %v, want ErrFilterMismatch", err)
	}
	if _, err := materializer.Check(ctx, consumer, first.SnapshotVersion+1000, filterKey); !errors.Is(err, snapshots.ErrVersionNotFound) {
		t.Fatalf("Check() unknown version = %v, want ErrVersionNotFound", err)
	}
	if _, err := materializer.Check(ctx, otherConsumer, first.SnapshotVersion, filterKey); !errors.Is(err, snapshots.ErrVersionForbidden) {
		t.Fatalf("Check() foreign version = %v, want ErrVersionForbidden", err)
	}

	// A second consumer gets its own version even for the same filter.
	other, err := materializer.Create(ctx, otherConsumer, filter)
	if err != nil {
		t.Fatalf("Create() for the other consumer: %v", err)
	}
	if other.SnapshotVersion == first.SnapshotVersion {
		t.Fatal("two consumers shared one snapshot version")
	}
	if _, err := materializer.Check(ctx, consumer, other.SnapshotVersion, filterKey); !errors.Is(err, snapshots.ErrVersionForbidden) {
		t.Fatalf("Check() foreign consumer version = %v, want ErrVersionForbidden", err)
	}
}

func TestSnapshotStatusFilter(t *testing.T) {
	f := newObserverFixture(t)
	seedSnapshotTasks(f, t)
	ctx := context.Background()

	const consumer = "cns_status"
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumer, ProjectAllowlist: []string{fixtureProject}})

	materializer := snapshots.New(f.h.Pool, snapshots.Options{TTL: time.Hour})
	version, err := materializer.Create(ctx, consumer, snapshots.Filter{
		ProjectID: ptr(snapshotProjectID(t)),
		Statuses:  []string{"failed"},
		Limit:     50,
	})
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}
	if got := snapshotItems(t, f, version.SnapshotVersion); got != 1 {
		t.Fatalf("items = %d, want 1 failed task", got)
	}
}

func TestSnapshotExpiry(t *testing.T) {
	f := newObserverFixture(t)
	seedSnapshotTasks(f, t)
	ctx := context.Background()

	const consumer = "cns_expiry"
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumer, ProjectAllowlist: []string{fixtureProject}})

	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	materializer := snapshots.New(f.h.Pool, snapshots.Options{
		TTL: time.Minute, Retention: 4, Now: func() time.Time { return now },
	})
	version, err := materializer.Create(ctx, consumer, snapshots.Filter{Limit: 50})
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}

	later := snapshots.New(f.h.Pool, snapshots.Options{
		TTL: time.Minute, Retention: 4, Now: func() time.Time { return now.Add(2 * time.Minute) },
	})
	if _, err := later.Check(ctx, consumer, version.SnapshotVersion, ""); !errors.Is(err, snapshots.ErrVersionExpired) {
		t.Fatalf("Check() after expiry = %v, want ErrVersionExpired", err)
	}
	pruned, err := later.Prune(ctx)
	if err != nil {
		t.Fatalf("Prune(): %v", err)
	}
	if pruned != 1 {
		t.Fatalf("pruned versions = %d, want 1", pruned)
	}
	if got := snapshotItems(t, f, version.SnapshotVersion); got != 0 {
		t.Fatalf("items after pruning = %d, want 0", got)
	}
}

func TestSnapshotRetention(t *testing.T) {
	f := newObserverFixture(t)
	seedSnapshotTasks(f, t)
	ctx := context.Background()

	const consumer = "cns_retention"
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumer, ProjectAllowlist: []string{fixtureProject}})

	materializer := snapshots.New(f.h.Pool, snapshots.Options{TTL: 24 * time.Hour, Retention: 2})
	var versions []int64
	for range 3 {
		version, err := materializer.Create(ctx, consumer, snapshots.Filter{Limit: 50})
		if err != nil {
			t.Fatalf("Create(): %v", err)
		}
		versions = append(versions, version.SnapshotVersion)
	}

	var live int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_snapshots WHERE consumer_id = $1`, consumer).Scan(&live); err != nil {
		t.Fatalf("count versions: %v", err)
	}
	if live != 2 {
		t.Fatalf("live versions = %d, want 2", live)
	}
	if _, err := materializer.Check(ctx, consumer, versions[0], ""); !errors.Is(err, snapshots.ErrVersionNotFound) {
		t.Fatalf("oldest version check = %v, want ErrVersionNotFound", err)
	}
	if got := snapshotItems(t, f, versions[0]); got != 0 {
		t.Fatalf("pruned version items = %d, want 0 (cascade)", got)
	}
}

func snapshotItems(t *testing.T, f *observerFixture, version int64) int {
	t.Helper()
	var count int
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM observer.observer_snapshot_items WHERE snapshot_version = $1`,
		version).Scan(&count); err != nil {
		t.Fatalf("count snapshot items: %v", err)
	}
	return count
}

func ptr[T any](value T) *T {
	return &value
}

// TestSnapshotPayloadCarriesContentRevision verifies that a materialized
// snapshot row keeps the lifecycle revision and the content revision as two
// distinct numbers from observer_task_metadata (migration 00006).
func TestSnapshotPayloadCarriesContentRevision(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()
	const consumer = "cns_content_revision"
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumer, ProjectAllowlist: []string{fixtureProject}})

	const taskID = "e1000000-0000-4000-8000-000000000001"
	base := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: fixtureProject, Status: "review",
		ReviewPolicy: "required", Revision: 9, ContentRevision: 4, UpdatedAt: base,
	})

	materializer := snapshots.New(f.h.Pool, snapshots.Options{TTL: time.Hour, Retention: 2})
	version, err := materializer.Create(ctx, consumer, snapshots.Filter{Limit: 50})
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}

	var raw []byte
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT payload FROM observer.observer_snapshot_items
		 WHERE snapshot_version = $1 AND task_id = $2`,
		version.SnapshotVersion, taskID).Scan(&raw); err != nil {
		t.Fatalf("read snapshot payload: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("decode snapshot payload: %v", err)
	}
	if payload["revision"] != float64(9) {
		t.Fatalf("payload revision = %v, want lifecycle 9", payload["revision"])
	}
	if payload["content_revision"] != float64(4) {
		t.Fatalf("payload content_revision = %v, want 4", payload["content_revision"])
	}
}

// TestSnapshotAllowlistIsEnforced: STORE-022 requires the consumer allowlist
// at creation and on every page.
func TestSnapshotAllowlistIsEnforced(t *testing.T) {
	f := newObserverFixture(t)
	seedSnapshotTasks(f, t)
	ctx := context.Background()

	const consumer = "cns_allowlist"
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumer, ProjectAllowlist: []string{fixtureProject}})
	beta := uuid.MustParse(fixtureSecondProject)

	materializer := snapshots.New(f.h.Pool, snapshots.Options{TTL: time.Hour, Retention: 4})

	// An unfiltered materialization contains only the allowlisted project.
	version, err := materializer.Create(ctx, consumer, snapshots.Filter{Limit: 50})
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}
	if got := snapshotItems(t, f, version.SnapshotVersion); got != 3 {
		t.Fatalf("items = %d, want 3 (the beta task is outside the allowlist)", got)
	}
	var foreign int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_snapshot_items
		 WHERE snapshot_version = $1 AND project_id <> $2`,
		version.SnapshotVersion, fixtureProject).Scan(&foreign); err != nil {
		t.Fatalf("count foreign items: %v", err)
	}
	if foreign != 0 {
		t.Fatalf("items of projects outside the allowlist = %d, want 0", foreign)
	}

	// The page shows the same tasks and never the beta task.
	var betaTask bool
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM observer.observer_snapshot_items
		 WHERE snapshot_version = $1 AND task_id = $2)`,
		version.SnapshotVersion, "e0000000-0000-4000-8000-000000000004").Scan(&betaTask); err != nil {
		t.Fatalf("check the beta item: %v", err)
	}
	if betaTask {
		t.Fatal("the materialized version contains a task outside the allowlist")
	}
	items, _, err := materializer.Page(ctx, consumer, version.SnapshotVersion, "", nil, 50)
	if err != nil {
		t.Fatalf("Page(): %v", err)
	}
	if len(items) != 3 {
		t.Fatalf("page items = %d, want 3", len(items))
	}
	for _, item := range items {
		if item.ProjectID.String() != fixtureProject {
			t.Fatalf("page item %s belongs to %s, outside the allowlist", item.TaskID, item.ProjectID)
		}
	}

	// A filter on a project outside the allowlist is refused.
	_, err = materializer.Create(ctx, consumer, snapshots.Filter{ProjectID: &beta, Limit: 50})
	if !errors.Is(err, snapshots.ErrFilterForbidden) {
		t.Fatalf("Create() for a project outside the allowlist = %v, want ErrFilterForbidden", err)
	}

	// Revoking the project after the version was created revokes the version:
	// the allowlist is checked on every page, not only at creation.
	f.h.Exec(`UPDATE observer.observer_consumers SET project_allowlist = '{}' WHERE consumer_id = $1`, consumer)
	if _, err := materializer.Check(ctx, consumer, version.SnapshotVersion, ""); !errors.Is(err, snapshots.ErrVersionForbidden) {
		t.Fatalf("Check() after the revocation = %v, want ErrVersionForbidden", err)
	}
	if _, _, err := materializer.Page(ctx, consumer, version.SnapshotVersion, "", nil, 50); !errors.Is(err, snapshots.ErrVersionForbidden) {
		t.Fatalf("Page() after the revocation = %v, want ErrVersionForbidden", err)
	}
}
