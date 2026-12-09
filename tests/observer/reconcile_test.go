//go:build integration

package observer_test

import (
	"context"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/observer/reconcile"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

func TestReconcileMaterializesWithoutAudit(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "d0000000-0000-4000-8000-000000000001"
	const runID = "d0000000-0000-4000-8000-000000000002"

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required"})
	f.seedRunWithGit(t, runID, taskID, 1, 7, fixtureHeadA)

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	result, err := engine.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile(): %v", err)
	}
	if result.Events != 1 {
		t.Fatalf("Reconcile() events = %d, want 1", result.Events)
	}

	event := loadEvent(t, f.h, taskID)
	const wantKey = "d0000000-0000-4000-8000-000000000001|d0000000-0000-4000-8000-000000000002|review|" + fixtureHeadA + "|7"
	if event.EventKey != wantKey {
		t.Fatalf("snapshot event_key = %q, want %q", event.EventKey, wantKey)
	}

	// The audit record of the same fingerprint must deduplicate against the
	// snapshot event (REC-005).
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runID, Type: "task.reviewed",
		Data: map[string]any{"status": "review"},
	})
	if result, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	} else if result.Events != 0 {
		t.Fatalf("Poll() events = %d, want 0 (snapshot duplicate)", result.Events)
	}
	if got := eventCount(t, f.h); got != 1 {
		t.Fatalf("event count = %d, want 1", got)
	}
}

func TestReconcileRecoversLostCursor(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "d0000000-0000-4000-8000-000000000011"
	const consumerID = "cns_recover"

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "failed"})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, Type: "task.failed",
		Data: map[string]any{"reason": "permanent_failure", "status": "failed"},
	})
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumerID, ProjectAllowlist: []string{fixtureProject}})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: consumerID, ProjectID: fixtureProject, EventTypes: []string{"failed"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	}
	if got := eventCount(t, f.h); got != 1 {
		t.Fatalf("event count = %d, want 1", got)
	}

	// Loss of the durable cursor.
	f.h.Exec(`DELETE FROM observer.observer_state`)
	// tasks.updated_at changes without a fingerprint change.
	f.h.Exec(`UPDATE tasks SET updated_at = now() + interval '1 hour' WHERE id = $1`, taskID)

	restarted := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	result, err := restarted.Poll(ctx)
	if err != nil {
		t.Fatalf("Poll() after cursor loss: %v", err)
	}
	if !result.Recovered {
		t.Fatal("Poll() did not report snapshot recovery")
	}
	if got := eventCount(t, f.h); got != 1 {
		t.Fatalf("event count after recovery = %d, want 1 (no duplicates)", got)
	}

	var cursor *int64
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT read_cursor FROM observer.observer_state WHERE id = 1`).Scan(&cursor); err != nil {
		t.Fatalf("read recovered cursor: %v", err)
	}
	if cursor == nil || *cursor == 0 {
		t.Fatalf("recovered read cursor = %v, want the audit high-water mark", cursor)
	}

	// Unacked deliveries survive recovery (ACC-OBS-016).
	var deliveries int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_deliveries WHERE status = 'pending'`).Scan(&deliveries); err != nil {
		t.Fatalf("count pending deliveries: %v", err)
	}
	if deliveries != 1 {
		t.Fatalf("pending deliveries = %d, want 1", deliveries)
	}
}

func TestReconcileEventWithoutRun(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const failedTask = "d0000000-0000-4000-8000-000000000021"
	const cancelledTask = "d0000000-0000-4000-8000-000000000022"
	const succeededRun = "d0000000-0000-4000-8000-000000000023"

	// A prior succeeded run must not be borrowed by either event (EVT-001b).
	f.h.SeedTask(testkit.TaskSeed{ID: failedTask, ProjectID: fixtureProject, Status: "failed"})
	f.seedRunWithGit(t, succeededRun, failedTask, 1, 4, fixtureHeadA)
	// task.failed without a status key and without a run_id: attempts
	// exhausted (resulting_status falls back to failed).
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: failedTask, Type: "task.failed",
		Data: map[string]any{"reason": "attempts_exhausted"},
	})

	f.h.SeedTask(testkit.TaskSeed{ID: cancelledTask, ProjectID: fixtureProject, Status: "cancelled"})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: cancelledTask, Type: "task.cancelled",
		Data: map[string]any{"status": "cancelled"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(): %v", err)
	}

	failed := loadEvent(t, f.h, failedTask)
	if failed.RunID != nil || failed.RunTaskRevision != nil {
		t.Fatalf("failed run metadata = %v/%v, want nil/nil", failed.RunID, failed.RunTaskRevision)
	}
	if failed.HeadCommit != nil {
		t.Fatalf("failed head_commit = %v, want nil", failed.HeadCommit)
	}
	if want := failedTask + "||failed||"; failed.EventKey != want {
		t.Fatalf("failed event_key = %q, want %q", failed.EventKey, want)
	}

	cancelled := loadEvent(t, f.h, cancelledTask)
	if cancelled.RunID != nil || cancelled.RunTaskRevision != nil {
		t.Fatalf("cancelled borrowed a run: %v/%v", cancelled.RunID, cancelled.RunTaskRevision)
	}
	if want := cancelledTask + "||cancelled||"; cancelled.EventKey != want {
		t.Fatalf("cancelled event_key = %q, want %q", cancelled.EventKey, want)
	}
}

func TestReconcileSubscriptionsAreNotRetroactive(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const firstTask = "d0000000-0000-4000-8000-000000000031"
	const secondTask = "d0000000-0000-4000-8000-000000000032"
	const consumerID = "cns_late"

	f.h.SeedTask(testkit.TaskSeed{ID: firstTask, ProjectID: fixtureProject, Status: "failed"})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: firstTask, Type: "task.failed",
		Data: map[string]any{"status": "failed"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	}

	// A subscription created after the event must not receive a backfill.
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumerID, ProjectAllowlist: []string{fixtureProject}})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: consumerID, ProjectID: fixtureProject, EventTypes: []string{"failed"},
	})
	if _, err := engine.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile() after subscription: %v", err)
	}
	if got := f.h.CountRows("observer.observer_deliveries"); got != 0 {
		t.Fatalf("backfilled deliveries = %d, want 0", got)
	}

	// A new event after the subscription is delivered normally.
	f.h.SeedTask(testkit.TaskSeed{ID: secondTask, ProjectID: fixtureProject, Status: "failed"})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: secondTask, Type: "task.failed",
		Data: map[string]any{"status": "failed"},
	})
	result, err := engine.Poll(ctx)
	if err != nil {
		t.Fatalf("Poll() with the new event: %v", err)
	}
	if result.Deliveries != 1 {
		t.Fatalf("deliveries for the new event = %d, want 1", result.Deliveries)
	}
}

func TestReconcileSupersedesReviewAfterNewRun(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "d0000000-0000-4000-8000-000000000041"
	const run1 = "d0000000-0000-4000-8000-000000000042"
	const run2 = "d0000000-0000-4000-8000-000000000043"

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required"})
	f.seedRunWithGit(t, run1, taskID, 1, 7, fixtureHeadA)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run1, Type: "task.reviewed",
		Data: map[string]any{"status": "review"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	}
	old := loadEvent(t, f.h, taskID)
	if old.RunID == nil || *old.RunID != run1 {
		t.Fatalf("first event run_id = %v, want %s", old.RunID, run1)
	}

	// changes_requested followed by a new run and a new review request.
	f.h.SetTaskStatus(taskID, "ready", time.Now().UTC().Add(time.Minute))
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run1, Type: "task.reviewed",
		Data: map[string]any{"status": "ready"},
	})
	f.h.SetTaskStatus(taskID, "review", time.Now().UTC().Add(2*time.Minute))
	f.seedRunWithGit(t, run2, taskID, 2, 9, fixtureHeadB)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run2, Type: "task.reviewed",
		Data: map[string]any{"status": "review"},
	})

	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll() after the new run: %v", err)
	}

	var oldSuperseded *time.Time
	var newRunID string
	var newKey string
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT superseded_at FROM observer.observer_events WHERE event_id = $1`, old.EventID).Scan(&oldSuperseded); err != nil {
		t.Fatalf("load old event: %v", err)
	}
	if oldSuperseded == nil {
		t.Fatal("old review_ready after a new run was not superseded")
	}
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT run_id::text, event_key FROM observer.observer_events WHERE task_id = $1 AND superseded_at IS NULL`,
		taskID).Scan(&newRunID, &newKey); err != nil {
		t.Fatalf("load new event: %v", err)
	}
	if newRunID != run2 {
		t.Fatalf("new event run_id = %s, want %s", newRunID, run2)
	}
	if newKey == old.EventKey {
		t.Fatal("new run produced the old event_key")
	}
}

func TestReconcileSkipsRetryableFailedProvenance(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "d0000000-0000-4000-8000-000000000051"
	const retryRun = "d0000000-0000-4000-8000-000000000052"

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "failed"})
	f.seedRunWithGit(t, retryRun, taskID, 1, 4, fixtureHeadA)
	// A retryable task.failed record has resulting_status = 'ready' and must
	// not provide provenance for a failed event.
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: retryRun, Type: "task.failed",
		Data: map[string]any{"status": "ready"},
	})
	// The latest status-producing record is the attempts_exhausted event
	// (no status key, no run).
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, Type: "task.failed",
		Data: map[string]any{"reason": "attempts_exhausted"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(): %v", err)
	}

	event := loadEvent(t, f.h, taskID)
	if event.RunID != nil || event.RunTaskRevision != nil {
		t.Fatalf("retryable record was borrowed: run_id=%v revision=%v", event.RunID, event.RunTaskRevision)
	}
}
