//go:build integration

package observer_test

import (
	"context"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/observer/reconcile"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

const (
	fixtureProject       = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
	fixtureSecondProject = "abbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	fixtureGitProfile    = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
	fixtureAgent         = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"

	fixtureHeadA = "abcdef0123456789abcdef0123456789abcdef01"
	fixtureHeadB = "abcdef0123456789abcdef0123456789abcdef02"
	fixtureBase  = "0123456789abcdef0123456789abcdef01234567"
)

type observerFixture struct {
	h *testkit.Harness
}

func newObserverFixture(t *testing.T) *observerFixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{})
	h.SeedProject(testkit.ProjectSeed{ID: fixtureProject, Name: "alpha"})
	h.SeedProject(testkit.ProjectSeed{ID: fixtureSecondProject, Name: "beta"})
	h.SeedGitProfile(testkit.GitProfileSeed{ID: fixtureGitProfile, ProjectID: fixtureProject})
	h.SeedAgent(testkit.AgentSeed{ID: fixtureAgent, ProjectID: fixtureProject})
	return &observerFixture{h: h}
}

// seedRunWithGit inserts a succeeded run and its Git result.
func (f *observerFixture) seedRunWithGit(t *testing.T, runID, taskID string, attempt int32,
	revision int64, head string) {
	t.Helper()
	f.h.SeedRun(testkit.RunSeed{
		ID:           runID,
		TaskID:       taskID,
		AgentID:      fixtureAgent,
		TaskRevision: revision,
		Attempt:      attempt,
		Status:       "succeeded",
		StartedAt:    time.Now().UTC().Add(-time.Hour),
		FinishedAt:   time.Now().UTC().Add(-30 * time.Minute),
	})
	f.h.SeedGitResult(testkit.GitResultSeed{
		RunID:        runID,
		GitProfileID: fixtureGitProfile,
		BaseCommit:   fixtureBase,
		HeadCommit:   head,
		ResultRef:    "refs/heads/taskmesh/" + runID,
	})
}

type eventRow struct {
	EventID         string
	EventKey        string
	EventType       string
	Status          string
	RunID           *string
	RunTaskRevision *int64
	HeadCommit      *string
	SourceCursor    string
	SupersededAt    *time.Time
}

func loadEvent(t *testing.T, h *testkit.Harness, taskID string) eventRow {
	t.Helper()
	var row eventRow
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT event_id::text, event_key, event_type, status, run_id::text, run_task_revision,
		        head_commit, source_cursor, superseded_at
		 FROM observer.observer_events WHERE task_id = $1`, taskID).
		Scan(&row.EventID, &row.EventKey, &row.EventType, &row.Status, &row.RunID,
			&row.RunTaskRevision, &row.HeadCommit, &row.SourceCursor, &row.SupersededAt); err != nil {
		t.Fatalf("load event of task %s: %v", taskID, err)
	}
	return row
}

func eventCount(t *testing.T, h *testkit.Harness) int {
	t.Helper()
	return h.CountRows("observer.observer_events")
}

func TestPollAuditAndSnapshotGiveOneIdentity(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "11111111-1111-4111-8111-111111111111"
	const runID = "22222222-2222-4222-8222-222222222222"

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required"})
	f.seedRunWithGit(t, runID, taskID, 1, 7, fixtureHeadA)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID,
		RunID:  runID,
		Type:   "task.reviewed",
		Data:   map[string]any{"status": "review", "revision": 8},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	result, err := engine.Poll(ctx)
	if err != nil {
		t.Fatalf("Poll(): %v", err)
	}
	if result.Events != 1 {
		t.Fatalf("Poll() events = %d, want 1", result.Events)
	}

	event := loadEvent(t, f.h, taskID)
	const wantKey = "11111111-1111-4111-8111-111111111111|22222222-2222-4222-8222-222222222222|review|" + fixtureHeadA + "|7"
	if event.EventKey != wantKey {
		t.Fatalf("event_key = %q, want %q", event.EventKey, wantKey)
	}
	if event.EventID != "560cfa76-7da4-58ce-8069-e88213c6978b" {
		t.Fatalf("event_id = %s, want the UUIDv5 test vector", event.EventID)
	}
	if event.RunID == nil || *event.RunID != runID {
		t.Fatalf("run_id = %v, want %s", event.RunID, runID)
	}
	if event.RunTaskRevision == nil || *event.RunTaskRevision != 7 {
		t.Fatalf("run_task_revision = %v, want 7", event.RunTaskRevision)
	}

	// A restart must not create a duplicate: a new engine continues from the
	// durable cursor.
	restarted := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if result, err := restarted.Poll(ctx); err != nil {
		t.Fatalf("Poll() after restart: %v", err)
	} else if result.Events != 0 {
		t.Fatalf("Poll() after restart events = %d, want 0", result.Events)
	}

	// Snapshot reconciliation of the same fingerprint yields the same key.
	if result, err := restarted.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(): %v", err)
	} else if result.Events != 0 {
		t.Fatalf("Reconcile() events = %d, want 0 (duplicate)", result.Events)
	}

	// tasks.updated_at without a fingerprint change must not create an event
	// (EVT-003, REC-005).
	f.h.Exec(`UPDATE tasks SET updated_at = now() + interval '1 hour' WHERE id = $1`, taskID)
	if result, err := restarted.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile() after updated_at bump: %v", err)
	} else if result.Events != 0 {
		t.Fatalf("Reconcile() after updated_at bump events = %d, want 0", result.Events)
	}
	if got := eventCount(t, f.h); got != 1 {
		t.Fatalf("event count = %d, want 1", got)
	}
}

func TestPollReviewPolicyNoneProducesNoReviewReady(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "33333333-3333-4333-8333-333333333333"
	const runID = "44444444-4444-4444-8444-444444444444"

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "done", ReviewPolicy: "none"})
	f.seedRunWithGit(t, runID, taskID, 1, 3, fixtureHeadA)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID,
		RunID:  runID,
		Type:   "task.completed",
		Data:   map[string]any{"status": "done"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	}

	event := loadEvent(t, f.h, taskID)
	if event.EventType != "done" {
		t.Fatalf("event_type = %q, want done", event.EventType)
	}
	var reviewReady int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_events WHERE event_type = 'review_ready'`).Scan(&reviewReady); err != nil {
		t.Fatalf("count review_ready: %v", err)
	}
	if reviewReady != 0 {
		t.Fatalf("review_ready count = %d, want 0 for review_policy=none", reviewReady)
	}
}

func TestPollBatchCursorAndRestart(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	taskIDs := []string{
		"10000000-0000-4000-8000-000000000001",
		"10000000-0000-4000-8000-000000000002",
		"10000000-0000-4000-8000-000000000003",
		"10000000-0000-4000-8000-000000000004",
		"10000000-0000-4000-8000-000000000005",
	}
	for _, taskID := range taskIDs {
		f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "failed"})
		f.h.SeedEvent(testkit.EventSeed{
			TaskID: taskID,
			Type:   "task.failed",
			Data:   map[string]any{"reason": "permanent_failure", "status": "failed"},
		})
	}

	// One bounded batch per transaction; an interruption between batches must
	// not lose or duplicate work.
	f.h.Exec(`INSERT INTO observer.observer_state (id, read_cursor) VALUES (1, 0)
		ON CONFLICT (id) DO UPDATE SET read_cursor = 0`)
	first := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 2})
	batch, more, err := first.PollBatch(ctx)
	if err != nil {
		t.Fatalf("PollBatch(): %v", err)
	}
	if batch.Records != 2 || batch.Events != 2 {
		t.Fatalf("first batch records/events = %d/%d, want 2/2", batch.Records, batch.Events)
	}
	if !more {
		t.Fatal("first full batch reported no more records")
	}
	var firstCursor *int64
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT read_cursor FROM observer.observer_state WHERE id = 1`).Scan(&firstCursor); err != nil {
		t.Fatalf("read cursor after the first batch: %v", err)
	}
	if firstCursor == nil || *firstCursor == 0 {
		t.Fatalf("read cursor after the first batch = %v, want a committed position", firstCursor)
	}

	// Simulated restart: a fresh engine continues from the committed cursor.
	restarted := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 2})
	result, err := restarted.Poll(ctx)
	if err != nil {
		t.Fatalf("Poll() after restart: %v", err)
	}
	if result.Events != 3 {
		t.Fatalf("Poll() after restart events = %d, want 3", result.Events)
	}

	var events, distinct int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*), count(DISTINCT event_key) FROM observer.observer_events`).Scan(&events, &distinct); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 5 || distinct != 5 {
		t.Fatalf("events/distinct = %d/%d, want 5/5", events, distinct)
	}

	if result, err := restarted.Poll(ctx); err != nil {
		t.Fatalf("final Poll(): %v", err)
	} else if result.Events != 0 {
		t.Fatalf("final Poll() events = %d, want 0", result.Events)
	}
}

func TestPollSupersedesOldReviewReady(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "55555555-5555-4555-8555-555555555555"
	const runID = "66666666-6666-4666-8666-666666666666"
	const consumerID = "cns_review"

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required"})
	f.seedRunWithGit(t, runID, taskID, 1, 7, fixtureHeadA)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runID, Type: "task.reviewed",
		Data: map[string]any{"status": "review"},
	})
	f.h.SeedConsumer(testkit.ConsumerSeed{
		ID: consumerID, ProjectAllowlist: []string{fixtureProject},
	})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: consumerID, ProjectID: fixtureProject,
		EventTypes: []string{"review_ready"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	}

	var createCursor int64
	var deliveryID string
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT delivery_id, delivery_cursor FROM observer.observer_deliveries WHERE consumer_id = $1`,
		consumerID).Scan(&deliveryID, &createCursor); err != nil {
		t.Fatalf("load delivery: %v", err)
	}

	// changes_requested moves the task back to ready; the old review_ready is
	// no longer actionable.
	f.h.SetTaskStatus(taskID, "ready", time.Now().UTC().Add(time.Minute))
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runID, Type: "task.reviewed",
		Data: map[string]any{"status": "ready"},
	})

	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll() after changes_requested: %v", err)
	}

	event := loadEvent(t, f.h, taskID)
	if event.SupersededAt == nil {
		t.Fatal("old review_ready was not superseded")
	}

	var supersededAt *time.Time
	var cursor int64
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT superseded_at, delivery_cursor FROM observer.observer_deliveries WHERE delivery_id = $1`,
		deliveryID).Scan(&supersededAt, &cursor); err != nil {
		t.Fatalf("load superseded delivery: %v", err)
	}
	if supersededAt == nil {
		t.Fatal("delivery was not superseded")
	}
	if cursor <= createCursor {
		t.Fatalf("delivery_cursor = %d, want > %d", cursor, createCursor)
	}

	var journal int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_delivery_mutations
		 WHERE delivery_id = $1 AND mutation = 'supersede'`, deliveryID).Scan(&journal); err != nil {
		t.Fatalf("count supersede journal: %v", err)
	}
	if journal != 1 {
		t.Fatalf("supersede journal rows = %d, want 1", journal)
	}
}

func TestPollDoneRequiresExplicitSubscription(t *testing.T) {
	t.Run("no subscription", func(t *testing.T) {
		f := newObserverFixture(t)
		ctx := context.Background()

		const taskID = "77777777-7777-4777-8777-777777777777"
		const runID = "88888888-8888-4888-8888-888888888888"
		f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "done"})
		f.seedRunWithGit(t, runID, taskID, 1, 4, fixtureHeadA)
		f.h.SeedEvent(testkit.EventSeed{
			TaskID: taskID, RunID: runID, Type: "task.completed",
			Data: map[string]any{"status": "done"},
		})

		engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
		result, err := engine.Poll(ctx)
		if err != nil {
			t.Fatalf("Poll(): %v", err)
		}
		if result.Events != 1 || result.Deliveries != 0 {
			t.Fatalf("events/deliveries = %d/%d, want 1/0", result.Events, result.Deliveries)
		}
		if got := loadEvent(t, f.h, taskID).EventType; got != "done" {
			t.Fatalf("event_type = %q, want done", got)
		}
	})

	t.Run("explicit done subscription", func(t *testing.T) {
		f := newObserverFixture(t)
		ctx := context.Background()

		const taskID = "99999999-9999-4999-8999-999999999991"
		const runID = "99999999-9999-4999-8999-999999999992"
		const consumerID = "cns_done"

		f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "done"})
		f.seedRunWithGit(t, runID, taskID, 1, 4, fixtureHeadA)
		f.h.SeedEvent(testkit.EventSeed{
			TaskID: taskID, RunID: runID, Type: "task.completed",
			Data: map[string]any{"status": "done"},
		})
		f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumerID, ProjectAllowlist: []string{fixtureProject}})
		f.h.SeedSubscription(testkit.SubscriptionSeed{
			ConsumerID: consumerID, ProjectID: fixtureProject,
			EventTypes: []string{"done"},
		})

		engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
		result, err := engine.Poll(ctx)
		if err != nil {
			t.Fatalf("Poll(): %v", err)
		}
		if result.Events != 1 || result.Deliveries != 1 {
			t.Fatalf("events/deliveries = %d/%d, want 1/1", result.Events, result.Deliveries)
		}
	})
}

func TestPollUnknownProjectIsUnrouted(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "aaaaaaa0-0000-4000-8000-000000000001"
	const consumerID = "cns_alpha"

	// The consumer is subscribed to alpha only; the event belongs to beta.
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumerID, ProjectAllowlist: []string{fixtureProject}})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: consumerID, ProjectID: fixtureProject, EventTypes: []string{"failed"},
	})

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureSecondProject, Status: "failed"})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, Type: "task.failed",
		Data: map[string]any{"reason": "permanent_failure", "status": "failed"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	result, err := engine.Poll(ctx)
	if err != nil {
		t.Fatalf("Poll(): %v", err)
	}
	if result.Events != 1 {
		t.Fatalf("events = %d, want 1 (the event is stored)", result.Events)
	}
	if result.Deliveries != 0 {
		t.Fatalf("deliveries = %d, want 0 (unrouted)", result.Deliveries)
	}
	if got := f.h.CountRows("observer.observer_deliveries"); got != 0 {
		t.Fatalf("delivery rows = %d, want 0", got)
	}
}
