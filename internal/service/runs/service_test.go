//go:build integration

package runs_test

import (
	"context"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	runs      *runs.Service
	claims    *claim.Service
	tasks     *tasks.Service
	harness   *testkit.Harness
	principal *auth.Principal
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
		ProjectID:    project.ID,
		Name:         "worker",
		Scopes:       []domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksCreate, domain.ScopeTasksExecute},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
		TokenHash:    "hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	return &fixture{
		runs:    runs.NewService(h.Pool, runs.DefaultLimits()),
		claims:  claim.NewService(h.Pool),
		tasks:   tasks.NewService(h.Pool),
		harness: h,
		principal: &auth.Principal{
			AgentID:      agent.ID,
			ProjectID:    project.ID,
			Name:         agent.Name,
			Scopes:       agent.Scopes,
			Capabilities: agent.Capabilities,
		},
	}
}

// claimRequest builds an explicit claim request.
func claimRequest(taskID domain.TaskID) claim.Request {
	return claim.Request{TaskID: &taskID}
}

// countEvents returns the number of events of a task.
func (f *fixture) countEvents(t *testing.T, taskID domain.TaskID) int {
	t.Helper()
	var count int
	if err := f.harness.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM task_events WHERE task_id = $1`, taskID).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	return count
}

// claimTaskFor claims an existing task.
func (f *fixture) claimTaskFor(t *testing.T, taskID domain.TaskID) claim.Result {
	t.Helper()
	result, err := f.claims.Claim(context.Background(), f.principal, claimRequest(taskID))
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return result
}

// claimTask creates a task and claims it.
func (f *fixture) claimTask(t *testing.T) (domain.Task, domain.Run) {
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
	return *result.Task, *result.Run
}

func TestHeartbeatExtendsTheLease(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	result, err := f.runs.Heartbeat(ctx, f.principal, runs.HeartbeatRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
	})
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if !result.LeaseExpiresAt.After(time.Now()) {
		t.Fatalf("lease = %v", result.LeaseExpiresAt)
	}
}

func TestHeartbeatOfExpiredRunRestoresTheLease(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	_, err := f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`,
		run.ID)
	if err != nil {
		t.Fatalf("expire run: %v", err)
	}

	result, err := f.runs.Heartbeat(ctx, f.principal, runs.HeartbeatRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
	})
	if err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}
	if !result.LeaseExpiresAt.After(time.Now()) {
		t.Fatalf("lease = %v", result.LeaseExpiresAt)
	}
}

func TestHeartbeatAfterTakeoverFails(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	_, err := f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`,
		run.ID)
	if err != nil {
		t.Fatalf("expire run: %v", err)
	}

	task, err := f.tasks.Get(ctx, f.principal, run.TaskID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if _, err := f.claims.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID}); err != nil {
		t.Fatalf("Takeover: %v", err)
	}

	_, err = f.runs.Heartbeat(ctx, f.principal, runs.HeartbeatRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
	})
	if domain.CodeOf(err) != domain.CodeLeaseLost {
		t.Fatalf("code = %q, want lease_lost", domain.CodeOf(err))
	}
}

func TestHeartbeatWithStaleFencingTokenFails(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	_, err := f.runs.Heartbeat(ctx, f.principal, runs.HeartbeatRequest{
		RunID: run.ID, FencingToken: run.FencingToken + 1,
	})
	if domain.CodeOf(err) != domain.CodeStaleFencingToken {
		t.Fatalf("code = %q, want stale_fencing_token", domain.CodeOf(err))
	}
}

func TestProgressStoresAnEvent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, run := f.claimTask(t)

	result, err := f.runs.Progress(ctx, f.principal, runs.ProgressRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		ClientEventID: "progress-1",
		Message:       "half way",
	})
	if err != nil {
		t.Fatalf("Progress: %v", err)
	}
	if result.Duplicate {
		t.Fatal("the event must be new")
	}
	if result.Event.Type != eventstore.TypeRunProgress {
		t.Fatalf("type = %q", result.Event.Type)
	}
	if result.Event.Data["message"] != "half way" {
		t.Fatalf("data = %v", result.Event.Data)
	}

	events, err := f.runs.Events(ctx, f.principal, eventstore.Filter{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	found := false
	for _, event := range events {
		if event.Type == eventstore.TypeRunProgress {
			found = true
		}
	}
	if !found {
		t.Fatal("the progress event must be listed")
	}
}

func TestDuplicateProgressEventIsNotStoredTwice(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	req := runs.ProgressRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		ClientEventID: "progress-1",
		Message:       "half way",
	}
	first, err := f.runs.Progress(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Progress: %v", err)
	}
	second, err := f.runs.Progress(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Progress replay: %v", err)
	}
	if !second.Duplicate {
		t.Fatal("the second event must be a duplicate")
	}
	if second.Event.Cursor != first.Event.Cursor {
		t.Fatalf("the duplicate must return the stored event: %d != %d",
			second.Event.Cursor, first.Event.Cursor)
	}

	var count int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_events WHERE run_id = $1 AND type = 'run.progress'`,
		run.ID).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if count != 1 {
		t.Fatalf("progress events = %d, want 1", count)
	}
}

func TestProgressAfterTakeoverIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	_, err := f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`,
		run.ID)
	if err != nil {
		t.Fatalf("expire run: %v", err)
	}

	task, err := f.tasks.Get(ctx, f.principal, run.TaskID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if _, err := f.claims.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID}); err != nil {
		t.Fatalf("Takeover: %v", err)
	}

	_, err = f.runs.Progress(ctx, f.principal, runs.ProgressRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		ClientEventID: "progress-1",
	})
	if domain.CodeOf(err) != domain.CodeLeaseLost {
		t.Fatalf("code = %q, want lease_lost", domain.CodeOf(err))
	}

	var count int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_events WHERE run_id = $1 AND type = 'run.progress'`,
		run.ID).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if count != 0 {
		t.Fatalf("progress events = %d, want 0", count)
	}
}

func TestProgressRejectsOversizedPayload(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	large := make([]byte, runs.MaxEventBytes+1024)
	for i := range large {
		large[i] = 'a'
	}

	_, err := f.runs.Progress(ctx, f.principal, runs.ProgressRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Message: string(large),
	})
	if domain.CodeOf(err) != domain.CodePayloadTooLarge {
		t.Fatalf("code = %q, want payload_too_large", domain.CodeOf(err))
	}
}

func TestProgressRenewsTheLease(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	result, err := f.runs.Progress(ctx, f.principal, runs.ProgressRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		ClientEventID: "progress-1",
		RenewLease:    true,
		LeaseSeconds:  600,
	})
	if err != nil {
		t.Fatalf("Progress: %v", err)
	}
	if result.LeaseExpiresAt == nil {
		t.Fatal("the lease must be renewed")
	}
	if result.LeaseExpiresAt.Before(time.Now().Add(time.Minute)) {
		t.Fatalf("lease = %v", result.LeaseExpiresAt)
	}
}

func TestEventsAreCursorCompatible(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, run := f.claimTask(t)

	for i := 0; i < 3; i++ {
		if _, err := f.runs.Progress(ctx, f.principal, runs.ProgressRequest{
			RunID: run.ID, FencingToken: run.FencingToken,
			ClientEventID: "progress-" + string(rune('a'+i)),
		}); err != nil {
			t.Fatalf("Progress: %v", err)
		}
	}

	first, err := f.runs.Events(ctx, f.principal, eventstore.Filter{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(first) < 4 {
		t.Fatalf("events = %d", len(first))
	}

	second, err := f.runs.Events(ctx, f.principal, eventstore.Filter{
		TaskID: &task.ID, After: first[1].Cursor,
	})
	if err != nil {
		t.Fatalf("Events after cursor: %v", err)
	}
	if len(second) != len(first)-2 {
		t.Fatalf("events after cursor = %d, want %d", len(second), len(first)-2)
	}
}

func TestEventsRejectOtherProject(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, _ := f.claimTask(t)

	other := &auth.Principal{
		AgentID:   domain.NewAgentID(),
		ProjectID: domain.NewProjectID(),
		Scopes:    []domain.Scope{domain.ScopeTasksRead},
	}
	_, err := f.runs.Events(ctx, other, eventstore.Filter{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeProjectForbidden {
		t.Fatalf("code = %q, want project_forbidden", domain.CodeOf(err))
	}
}
