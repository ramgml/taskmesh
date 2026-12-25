//go:build integration

package observer_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	observerMigrate "github.com/taskmesh/taskmesh/internal/observer/migrate"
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
	// done is created only under an explicit subscription (EVT-008); the test
	// is about review_ready, not about the done gate.
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: "cns_policy", ProjectAllowlist: []string{fixtureProject}})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: "cns_policy", ProjectID: fixtureProject, EventTypes: []string{"done"},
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

	// STORE-023 / notes §9: delivery_cursor equals the mutation_seq of the
	// last real mutation of the delivery, and the supersede row is that last
	// mutation.
	var lastMutation string
	var lastSequence int64
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT mutation, mutation_seq FROM observer.observer_delivery_mutations
		 WHERE delivery_id = $1 ORDER BY mutation_seq DESC LIMIT 1`,
		deliveryID).Scan(&lastMutation, &lastSequence); err != nil {
		t.Fatalf("load the last delivery mutation: %v", err)
	}
	if lastMutation != "supersede" || lastSequence != cursor {
		t.Fatalf("last mutation = %q/%d, want supersede/%d", lastMutation, lastSequence, cursor)
	}
	var mismatched int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_deliveries AS d
		 JOIN (SELECT delivery_id, max(mutation_seq) AS sequence
		       FROM observer.observer_delivery_mutations GROUP BY delivery_id) AS m
		   ON m.delivery_id = d.delivery_id
		 WHERE d.delivery_cursor <> m.sequence`).Scan(&mismatched); err != nil {
		t.Fatalf("check the delivery cursor invariant: %v", err)
	}
	if mismatched != 0 {
		t.Fatalf("deliveries with delivery_cursor != max(mutation_seq) = %d, want 0", mismatched)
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
		// EVT-002/EVT-008: without an explicit subscription the done event is
		// not created at all, not merely left without a delivery.
		if result.Events != 0 || result.Deliveries != 0 {
			t.Fatalf("events/deliveries = %d/%d, want 0/0", result.Events, result.Deliveries)
		}
		if got := eventCount(t, f.h); got != 0 {
			t.Fatalf("stored events = %d, want 0", got)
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

func TestPollProvenanceIsPerTask(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const matchedTask = "b0000000-0000-4000-8000-000000000001"
	const gatedTask = "b0000000-0000-4000-8000-000000000002"

	// The matched task has a status-producing record for failed; the gated
	// task is live failed too, but its own record is the retryable failed
	// record with resulting_status = ready (EVT-011).
	f.h.SeedTask(testkit.TaskSeed{ID: matchedTask, ProjectID: fixtureProject, Status: "failed"})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: matchedTask, Type: "task.failed",
		Data: map[string]any{"status": "failed"},
	})
	var matchedCursor int64
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT source_cursor FROM observer_event_metadata WHERE task_id = $1`,
		matchedTask).Scan(&matchedCursor); err != nil {
		t.Fatalf("read the audit cursor of the matched task: %v", err)
	}

	// Point the durable cursor at the start of the audit stream: without it
	// the first Poll runs snapshot recovery, which materializes the live state
	// of both tasks and hides the audit gate.
	f.h.Exec(`INSERT INTO observer.observer_state (id, read_cursor) VALUES (1, 0)
		ON CONFLICT (id) DO UPDATE SET read_cursor = 0`)

	f.h.SeedTask(testkit.TaskSeed{ID: gatedTask, ProjectID: fixtureProject, Status: "failed"})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: gatedTask, Type: "task.failed",
		Data: map[string]any{"status": "ready"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	}

	if got := f.h.CountRows("observer.observer_events"); got != 1 {
		t.Fatalf("stored events = %d, want 1 (only the matched task)", got)
	}
	event := loadEvent(t, f.h, matchedTask)
	if want := fmt.Sprintf("tm_evt_%d", matchedCursor); event.SourceCursor != want {
		t.Fatalf("source_cursor = %q, want the cursor of the task itself %q", event.SourceCursor, want)
	}
	var gated int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_events WHERE task_id = $1`, gatedTask).Scan(&gated); err != nil {
		t.Fatalf("count events of the gated task: %v", err)
	}
	if gated != 0 {
		t.Fatalf("events of the gated task = %d, want 0 (EVT-011 gate, no foreign provenance)", gated)
	}
}

func TestPollSkipsInvalidHeadCommitWithoutLosingTheBatch(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const validTask = "b0000000-0000-4000-8000-000000000011"
	const validRun = "b0000000-0000-4000-8000-000000000012"
	const invalidTask = "b0000000-0000-4000-8000-000000000013"
	const invalidRun = "b0000000-0000-4000-8000-000000000014"

	f.h.SeedTask(testkit.TaskSeed{ID: validTask, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required"})
	f.seedRunWithGit(t, validRun, validTask, 1, 7, fixtureHeadA)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: validTask, RunID: validRun, Type: "task.reviewed",
		Data: map[string]any{"status": "review"},
	})

	// A shortened head_commit cannot form an event_key: the run is skipped
	// with a warning and the rest of the batch is committed.
	f.h.SeedTask(testkit.TaskSeed{ID: invalidTask, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required"})
	f.seedRunWithGit(t, invalidRun, invalidTask, 1, 7, "abc1234")
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: invalidTask, RunID: invalidRun, Type: "task.reviewed",
		Data: map[string]any{"status": "review"},
	})

	var logs bytes.Buffer
	engine := reconcile.New(f.h.Pool, reconcile.Options{
		Schema: "public", BatchSize: 10,
		Logger: slog.New(slog.NewTextHandler(&logs, nil)),
	})
	result, err := engine.Poll(ctx)
	if err != nil {
		t.Fatalf("Poll() aborted the batch: %v", err)
	}
	if result.Events != 1 {
		t.Fatalf("events = %d, want 1 (the valid task)", result.Events)
	}
	if got := eventCount(t, f.h); got != 1 {
		t.Fatalf("stored events = %d, want 1", got)
	}
	if got := loadEvent(t, f.h, validTask).EventType; got != "review_ready" {
		t.Fatalf("valid event_type = %q, want review_ready", got)
	}
	if !strings.Contains(logs.String(), invalidTask) {
		t.Fatalf("warning log does not name the skipped task %s: %s", invalidTask, logs.String())
	}
}

func TestPollPersistsRunTaskRevisionAboveInt32(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	version, err := observerMigrate.CurrentVersion(ctx, f.h.Pool)
	if err != nil {
		t.Fatalf("current schema version: %v", err)
	}
	expectedVersion, err := observerMigrate.ExpectedVersion()
	if err != nil {
		t.Fatalf("expected schema version: %v", err)
	}
	if version != expectedVersion {
		t.Fatalf("observer schema version = %d, want %d", version, expectedVersion)
	}
	if err := observerMigrate.CheckVersion(ctx, f.h.Pool); err != nil {
		t.Fatalf("CheckVersion(): %v", err)
	}

	const taskID = "b0000000-0000-4000-8000-000000000021"
	const runID = "b0000000-0000-4000-8000-000000000022"
	const revision int64 = 1 << 33

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "failed"})
	f.seedRunWithGit(t, runID, taskID, 1, revision, fixtureHeadA)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runID, Type: "task.failed",
		Data: map[string]any{"status": "failed"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	}

	event := loadEvent(t, f.h, taskID)
	if event.RunTaskRevision == nil || *event.RunTaskRevision != revision {
		t.Fatalf("stored run_task_revision = %v, want %d", event.RunTaskRevision, revision)
	}
	wantKey := fmt.Sprintf("%s|%s|failed|%s|%d", taskID, runID, fixtureHeadA, revision)
	if event.EventKey != wantKey {
		t.Fatalf("event_key = %q, want %q", event.EventKey, wantKey)
	}
}

// TestPollSupersedesBeforeIssuingNewDeliveries: a changed fingerprint produces
// the new actionable event only after the old one is superseded in the same
// transaction (STORE-018), so the old and the new review_ready are never
// actionable at the same time.
func TestPollSupersedesBeforeIssuingNewDeliveries(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const taskID = "b0000000-0000-4000-8000-000000000031"
	const run1 = "b0000000-0000-4000-8000-000000000032"
	const run2 = "b0000000-0000-4000-8000-000000000033"
	const consumerID = "cns_fingerprint"

	f.h.SeedTask(testkit.TaskSeed{ID: taskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required"})
	f.seedRunWithGit(t, run1, taskID, 1, 7, fixtureHeadA)
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumerID, ProjectAllowlist: []string{fixtureProject}})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: consumerID, ProjectID: fixtureProject, EventTypes: []string{"review_ready"},
	})
	f.h.Exec(`INSERT INTO observer.observer_state (id, read_cursor) VALUES (1, 0)
		ON CONFLICT (id) DO UPDATE SET read_cursor = 0`)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run1, Type: "task.reviewed",
		Data: map[string]any{"status": "review"},
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll(): %v", err)
	}

	// The task stays in review, but a newer canonical run changes the
	// fingerprint; both records are processed by one poll.
	f.seedRunWithGit(t, run2, taskID, 2, 9, fixtureHeadB)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run2, Type: "task.reviewed",
		Data: map[string]any{"status": "review"},
	})
	if _, err := engine.Poll(ctx); err != nil {
		t.Fatalf("Poll() after the new run: %v", err)
	}

	var oldSuperseded, newSuperseded *time.Time
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT superseded_at FROM observer.observer_events WHERE task_id = $1 AND run_id = $2`,
		taskID, run1).Scan(&oldSuperseded); err != nil {
		t.Fatalf("load the old event: %v", err)
	}
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT superseded_at FROM observer.observer_events WHERE task_id = $1 AND run_id = $2`,
		taskID, run2).Scan(&newSuperseded); err != nil {
		t.Fatalf("load the new event: %v", err)
	}
	if oldSuperseded == nil {
		t.Fatal("the old review_ready was not superseded")
	}
	if newSuperseded != nil {
		t.Fatal("the new review_ready was superseded")
	}

	// Exactly one pending actionable delivery: the one of the new event.
	var actionable int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_deliveries
		 WHERE consumer_id = $1 AND status = 'pending' AND superseded_at IS NULL`,
		consumerID).Scan(&actionable); err != nil {
		t.Fatalf("count actionable deliveries: %v", err)
	}
	if actionable != 1 {
		t.Fatalf("actionable deliveries = %d, want 1 (only the new event)", actionable)
	}
	var oldDeliverySuperseded *time.Time
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT d.superseded_at FROM observer.observer_deliveries AS d
		 JOIN observer.observer_events AS e ON e.event_id = d.event_id
		 WHERE e.task_id = $1 AND e.run_id = $2`, taskID, run1).Scan(&oldDeliverySuperseded); err != nil {
		t.Fatalf("load the old delivery: %v", err)
	}
	if oldDeliverySuperseded == nil {
		t.Fatal("the delivery of the old event was not superseded")
	}
}
