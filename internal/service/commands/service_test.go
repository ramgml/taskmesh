//go:build integration

package commands_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	commands  *commands.Service
	claims    *claim.Service
	runs      *runs.Service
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
		ProjectID: project.ID,
		Name:      "worker",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead, domain.ScopeTasksCreate,
			domain.ScopeTasksExecute, domain.ScopeReview, domain.ScopeAdministration,
		},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
		TokenHash:    "hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	return &fixture{
		commands: commands.NewService(h.Pool),
		claims:   claim.NewService(h.Pool),
		runs:     runs.NewService(h.Pool, runs.DefaultLimits()),
		tasks:    tasks.NewService(h.Pool),
		harness:  h,
		principal: &auth.Principal{
			AgentID:      agent.ID,
			ProjectID:    project.ID,
			Name:         agent.Name,
			Scopes:       agent.Scopes,
			Capabilities: agent.Capabilities,
		},
	}
}

// createTask stores a task.
func (f *fixture) createTask(t *testing.T, req tasks.CreateRequest) domain.Task {
	t.Helper()
	if req.Title == "" {
		req.Title = "task"
	}
	task, err := f.tasks.Create(context.Background(), f.principal, req)
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	return task
}

// claimTask claims a task.
func (f *fixture) claimTask(t *testing.T, taskID domain.TaskID) domain.Run {
	t.Helper()
	result, err := f.claims.Claim(context.Background(), f.principal,
		claim.Request{TaskID: &taskID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return *result.Run
}

// latestReviewedEvent returns the payload of the newest task.reviewed event.
func (f *fixture) latestReviewedEvent(t *testing.T, taskID domain.TaskID) map[string]any {
	t.Helper()
	var data []byte
	if err := f.harness.Pool.QueryRow(context.Background(),
		`SELECT data FROM task_events WHERE task_id = $1 AND type = 'task.reviewed'
		 ORDER BY cursor DESC LIMIT 1`, taskID).Scan(&data); err != nil {
		t.Fatalf("read the reviewed event: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatalf("decode the reviewed event: %v", err)
	}
	return payload
}

func TestCancelClosesTheRunAndBlocksTheDependents(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency := f.createTask(t, tasks.CreateRequest{Title: "first"})
	dependent := f.createTask(t, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})
	run := f.claimTask(t, dependency.ID)

	cancelled, err := f.commands.Cancel(ctx, f.principal, commands.CancelRequest{
		TaskID: dependency.ID, Reason: "not needed",
	})
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	if cancelled.Status != domain.TaskStatusCancelled {
		t.Fatalf("status = %q", cancelled.Status)
	}

	var status string
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT status FROM task_runs WHERE id = $1`, run.ID).Scan(&status); err != nil {
		t.Fatalf("read run: %v", err)
	}
	if status != string(domain.RunStatusCancelled) {
		t.Fatalf("run status = %q", status)
	}

	refreshed, err := f.tasks.Get(ctx, f.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusBlocked {
		t.Fatalf("dependent status = %q, want blocked", refreshed.Status)
	}
}

func TestCancelIsIdempotentByRequestKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	req := commands.CancelRequest{TaskID: task.ID, RequestKey: "cancel-1"}

	first, err := f.commands.Cancel(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Cancel: %v", err)
	}
	second, err := f.commands.Cancel(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Cancel replay: %v", err)
	}
	if first.Revision != second.Revision {
		t.Fatalf("revision = %d != %d", second.Revision, first.Revision)
	}
}

func TestApproveMovesTheTaskToDone(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "reviewed", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	result, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionApproved, Summary: "looks good",
	})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if result.Task.Status != domain.TaskStatusDone {
		t.Fatalf("status = %q, want done", result.Task.Status)
	}
	if result.Review.Decision != domain.ReviewDecisionApproved {
		t.Fatalf("decision = %q", result.Review.Decision)
	}
}

func TestChangesRequestedMovesTheTaskToReady(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "reviewed", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	findingID := domain.NewReviewFindingID()
	result, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionChangesRequested, Summary: "fix the bug",
		Findings: []domain.ReviewFinding{{
			ID: findingID, Severity: "major",
			Body: "the parser drops the last token", Required: true,
		}},
	})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if result.Task.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", result.Task.Status)
	}
	if result.Task.AssignmentPolicy != domain.AssignmentPolicyPreferOriginal {
		t.Fatalf("policy = %q", result.Task.AssignmentPolicy)
	}
	if result.Task.PreferredAgentID == nil || *result.Task.PreferredAgentID != run.AgentID {
		t.Fatalf("preferred agent = %v", result.Task.PreferredAgentID)
	}
	if result.Task.PreferredUntil == nil {
		t.Fatal("the preference must have a deadline")
	}
	if len(result.Review.Findings) != 1 {
		t.Fatalf("findings = %d", len(result.Review.Findings))
	}

	// The decision event carries the phase and the full review beside the
	// legacy keys (SPEC FIND-005).
	event := f.latestReviewedEvent(t, task.ID)
	if event["phase"] != "decision" {
		t.Fatalf("phase = %v", event["phase"])
	}
	if event["task_id"] != string(task.ID) {
		t.Fatalf("task_id = %v", event["task_id"])
	}
	if event["task_revision"] != float64(result.Review.TaskRevision) {
		t.Fatalf("task_revision = %v, want %d", event["task_revision"], result.Review.TaskRevision)
	}
	if event["summary"] != "fix the bug" {
		t.Fatalf("summary = %v", event["summary"])
	}
	if head, ok := event["head_commit"].(string); !ok || head != result.Review.HeadCommit {
		t.Fatalf("head_commit = %v, want %q", event["head_commit"], result.Review.HeadCommit)
	}
	findings, ok := event["findings"].([]any)
	if !ok || len(findings) != 1 {
		t.Fatalf("findings = %v", event["findings"])
	}
	finding, ok := findings[0].(map[string]any)
	if !ok || finding["id"] != string(findingID) || finding["severity"] != "major" ||
		finding["body"] != "the parser drops the last token" || finding["required"] != true {
		t.Fatalf("finding = %v", findings[0])
	}
	if event["decision"] != string(domain.ReviewDecisionChangesRequested) ||
		event["review_id"] != string(result.Review.ID) ||
		event["head"] != result.Review.HeadCommit ||
		event["revision"] != float64(result.Task.Revision) ||
		event["status"] != string(domain.TaskStatusReady) {
		t.Fatalf("legacy fields are missing: %v", event)
	}
	if result.Task.FailedAttempts != 0 {
		t.Fatalf("failed attempts = %d", result.Task.FailedAttempts)
	}
}

func TestChangesRequestedAllowsTheNextClaim(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "reviewed", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if _, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionChangesRequested,
	}); err != nil {
		t.Fatalf("Review: %v", err)
	}

	second := f.claimTask(t, task.ID)
	if second.ID == run.ID {
		t.Fatal("the rework must use a new run")
	}
	if second.ContinuationOf == nil || *second.ContinuationOf != run.ID {
		t.Fatalf("continuation of = %v", second.ContinuationOf)
	}
	if second.ReviewID == nil {
		t.Fatal("the continuation must reference the review")
	}
}

func TestReviewRejectsAForeignRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "reviewed", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	other := f.createTask(t, tasks.CreateRequest{Title: "other"})
	otherRun := f.claimTask(t, other.ID)
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	_, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: otherRun.ID, TaskRevision: task.Revision,
		Decision: domain.ReviewDecisionApproved,
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
}

func TestReviewRejectsAMismatchingRevision(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "reviewed", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	_, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: task.Revision + 5,
		Decision: domain.ReviewDecisionApproved,
	})
	if domain.CodeOf(err) != domain.CodeInvalidState {
		t.Fatalf("code = %q, want invalid_state", domain.CodeOf(err))
	}
}

func TestResolveReleasesTheOperatorHold(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Block(ctx, f.principal, runs.BlockRequest{
		RunID: run.ID, FencingToken: run.FencingToken, Reason: "need input",
	}); err != nil {
		t.Fatalf("Block: %v", err)
	}

	resolved, err := f.commands.Resolve(ctx, f.principal, commands.ResolveRequest{
		TaskID: task.ID, Decision: "the input arrived",
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if resolved.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", resolved.Status)
	}
}

func TestResolveFailsWithUnmetDependencies(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency := f.createTask(t, tasks.CreateRequest{Title: "first"})
	dependent := f.createTask(t, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})
	run := f.claimTask(t, dependency.ID)
	if _, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "permanent", Message: "broken"},
	}); err != nil {
		t.Fatalf("Fail: %v", err)
	}

	_, err := f.commands.Resolve(ctx, f.principal, commands.ResolveRequest{
		TaskID: dependent.ID, Decision: "try again",
	})
	if domain.CodeOf(err) != domain.CodeDependenciesUnsat {
		t.Fatalf("code = %q, want dependencies_unsatisfied", domain.CodeOf(err))
	}
}

func TestRequeueReturnsTheTaskToTheQueue(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "permanent", Message: "broken"},
	}); err != nil {
		t.Fatalf("Fail: %v", err)
	}

	requeued, err := f.commands.Requeue(ctx, f.principal, commands.RequeueRequest{
		TaskID: task.ID, AdditionalAttempts: 2, Reason: "try again",
	})
	if err != nil {
		t.Fatalf("Requeue: %v", err)
	}
	if requeued.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", requeued.Status)
	}
	if requeued.MaxAttempts != task.MaxAttempts+2 {
		t.Fatalf("max attempts = %d", requeued.MaxAttempts)
	}
}

func TestRequeueRequiresAdditionalAttemptsForExhaustedBudget(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work", MaxAttempts: 1})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "temporary", Message: "flaky", Retryable: true},
	}); err != nil {
		t.Fatalf("Fail: %v", err)
	}

	_, err := f.commands.Requeue(ctx, f.principal, commands.RequeueRequest{
		TaskID: task.ID, Reason: "try again",
	})
	if domain.CodeOf(err) != domain.CodeAttemptsExhausted {
		t.Fatalf("code = %q, want attempts_exhausted", domain.CodeOf(err))
	}
}

func TestRequeueKeepsTheRunHistory(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "permanent", Message: "broken"},
	}); err != nil {
		t.Fatalf("Fail: %v", err)
	}
	if _, err := f.commands.Requeue(ctx, f.principal, commands.RequeueRequest{
		TaskID: task.ID, Reason: "try again",
	}); err != nil {
		t.Fatalf("Requeue: %v", err)
	}

	var count int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID).Scan(&count); err != nil {
		t.Fatalf("count runs: %v", err)
	}
	if count != 1 {
		t.Fatalf("runs = %d, want 1", count)
	}
}

func TestBlockedTaskWaitsForTheResolveAfterRequeue(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency := f.createTask(t, tasks.CreateRequest{Title: "first"})
	dependent := f.createTask(t, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})
	run := f.claimTask(t, dependency.ID)
	if _, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "permanent", Message: "broken"},
	}); err != nil {
		t.Fatalf("Fail: %v", err)
	}

	// The dependent is blocked by the failed dependency.
	refreshed, err := f.tasks.Get(ctx, f.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusBlocked {
		t.Fatalf("status = %q, want blocked", refreshed.Status)
	}

	// The operator requeues the dependency.
	if _, err := f.commands.Requeue(ctx, f.principal, commands.RequeueRequest{
		TaskID: dependency.ID, Reason: "try again",
	}); err != nil {
		t.Fatalf("Requeue: %v", err)
	}

	// The dependent stays blocked until an explicit resolve.
	refreshed, err = f.tasks.Get(ctx, f.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusBlocked {
		t.Fatalf("status = %q, want blocked", refreshed.Status)
	}

	resolved, err := f.commands.Resolve(ctx, f.principal, commands.ResolveRequest{
		TaskID: dependent.ID, Decision: "continue",
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	// The requeued dependency is not done yet, so the dependent waits in
	// pending instead of ready.
	if resolved.Status != domain.TaskStatusPending {
		t.Fatalf("status = %q, want pending", resolved.Status)
	}
}

func TestCancelAfterCompleteIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	_, err := f.commands.Cancel(ctx, f.principal, commands.CancelRequest{
		TaskID: task.ID, Reason: "too late",
	})
	if domain.CodeOf(err) != domain.CodeInvalidState {
		t.Fatalf("code = %q, want invalid_state", domain.CodeOf(err))
	}
}

func TestReviewRequiresTheReviewScope(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	limited := &auth.Principal{
		AgentID:   f.principal.AgentID,
		ProjectID: f.principal.ProjectID,
		Scopes:    []domain.Scope{domain.ScopeTasksRead},
	}
	_, err := f.commands.Review(ctx, limited, commands.ReviewRequest{
		TaskID: task.ID, RunID: domain.NewRunID(),
		Decision: domain.ReviewDecisionApproved,
	})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}

func TestRequeueRequiresTheAdministrationScope(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	limited := &auth.Principal{
		AgentID:   f.principal.AgentID,
		ProjectID: f.principal.ProjectID,
		Scopes:    []domain.Scope{domain.ScopeTasksRead},
	}
	_, err := f.commands.Requeue(ctx, limited, commands.RequeueRequest{TaskID: task.ID})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}

func TestRejectedReviewLeavesTheTaskUntouched(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	before := time.Now().UTC()

	_, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: domain.NewRunID(),
		Decision: domain.ReviewDecisionApproved,
	})
	if err == nil {
		t.Fatal("the review must fail")
	}

	refreshed, err := f.tasks.Get(ctx, f.principal, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Revision != task.Revision {
		t.Fatalf("revision = %d, want %d", refreshed.Revision, task.Revision)
	}
	_ = before
}

// driveToSecondReview runs a task through a first changes_requested review
// with three findings and a second completed run, so the task waits in
// review with a previous changes_requested review to resolve against
// (SPEC FIND-014).
func (f *fixture) driveToSecondReview(t *testing.T) (domain.Task, domain.Run, []domain.ReviewFindingID) {
	t.Helper()
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "reviewed twice", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete first run: %v", err)
	}

	findingIDs := []domain.ReviewFindingID{
		domain.NewReviewFindingID(), domain.NewReviewFindingID(), domain.NewReviewFindingID(),
	}
	findings := make([]domain.ReviewFinding, 0, len(findingIDs))
	for _, id := range findingIDs {
		findings = append(findings, domain.ReviewFinding{
			ID: id, Severity: "major", Body: "finding " + string(id), Required: true,
		})
	}
	if _, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionChangesRequested, Summary: "fix",
		Findings: findings,
	}); err != nil {
		t.Fatalf("first Review: %v", err)
	}

	second := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: second.ID, FencingToken: second.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete second run: %v", err)
	}
	return task, second, findingIDs
}

func TestReviewResolvesSubsetOfPreviousFindings(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task, run, findingIDs := f.driveToSecondReview(t)

	resolved := []domain.ReviewFindingID{findingIDs[1], findingIDs[0]}
	req := commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionApproved, Summary: "fixed",
		ResolvedFindingIDs: resolved, RequestKey: "approve-resolved-1",
	}
	result, err := f.commands.Review(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if result.Task.Status != domain.TaskStatusDone {
		t.Fatalf("status = %q, want done", result.Task.Status)
	}
	if len(result.Review.ResolvedFindingIDs) != len(resolved) ||
		result.Review.ResolvedFindingIDs[0] != resolved[0] ||
		result.Review.ResolvedFindingIDs[1] != resolved[1] {
		t.Fatalf("resolved = %v, want %v", result.Review.ResolvedFindingIDs, resolved)
	}

	// task_get exposes the same ids on the new review and an empty array
	// (not null) on the previous one (SPEC FIND-014).
	detail, err := f.tasks.GetDetail(ctx, f.principal, task.ID, 0)
	if err != nil {
		t.Fatalf("GetDetail: %v", err)
	}
	if detail.LastReview == nil || len(detail.LastReview.ResolvedFindingIDs) != 2 {
		t.Fatalf("last review resolved = %+v", detail.LastReview)
	}
	encoded, err := json.Marshal(detail.LastReview)
	if err != nil {
		t.Fatalf("marshal last review: %v", err)
	}
	if !json.Valid(encoded) || len(detail.Reviews) != 2 {
		t.Fatalf("reviews = %d", len(detail.Reviews))
	}
	previous := detail.Reviews[1]
	if previous.ResolvedFindingIDs == nil || len(previous.ResolvedFindingIDs) != 0 {
		t.Fatalf("previous resolved = %v, want empty non-nil", previous.ResolvedFindingIDs)
	}
	previousJSON, err := json.Marshal(previous)
	if err != nil {
		t.Fatalf("marshal previous review: %v", err)
	}
	if !strings.Contains(string(previousJSON), `"resolved_finding_ids":[]`) {
		t.Fatalf("previous review JSON = %s", previousJSON)
	}

	// An exact replay returns the stored review; the same key with
	// different resolved ids is an idempotency conflict, which proves
	// the ids are part of the request fingerprint.
	replayed, err := f.commands.Review(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Review replay: %v", err)
	}
	if replayed.Review.ID != result.Review.ID ||
		len(replayed.Review.ResolvedFindingIDs) != 2 {
		t.Fatalf("replayed review = %+v", replayed.Review)
	}
	conflicting := req
	conflicting.ResolvedFindingIDs = []domain.ReviewFindingID{findingIDs[2]}
	if _, err := f.commands.Review(ctx, f.principal, conflicting); domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("conflicting replay code = %q, want idempotency_conflict (err=%v)", domain.CodeOf(err), err)
	}
}

func TestReviewRejectsUnknownResolvedFindingID(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task, run, _ := f.driveToSecondReview(t)

	unknown := domain.NewReviewFindingID()
	_, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionApproved, Summary: "fixed",
		ResolvedFindingIDs: []domain.ReviewFindingID{unknown},
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request (err=%v)", domain.CodeOf(err), err)
	}
	if detail, ok := domain.DetailOf(err, "finding_id"); !ok || detail != string(unknown) {
		t.Fatalf("finding_id detail = %v, want %s", detail, unknown)
	}
}

func TestReviewRejectsDuplicateResolvedFindingID(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task, run, findingIDs := f.driveToSecondReview(t)

	_, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionApproved, Summary: "fixed",
		ResolvedFindingIDs: []domain.ReviewFindingID{findingIDs[0], findingIDs[0]},
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request (err=%v)", domain.CodeOf(err), err)
	}
}

func TestReviewRejectsResolvedIDsWithoutPreviousChangesRequested(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "first review", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	_, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionApproved, Summary: "fixed",
		ResolvedFindingIDs: []domain.ReviewFindingID{domain.NewReviewFindingID()},
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request (err=%v)", domain.CodeOf(err), err)
	}
}

func TestReviewWithEmptyResolvedIDsKeepsPreviousBehaviour(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "first review", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	run := f.claimTask(t, task.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	result, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: run.ID, TaskRevision: run.TaskRevision,
		Decision: domain.ReviewDecisionApproved, Summary: "looks good",
		ResolvedFindingIDs: []domain.ReviewFindingID{},
	})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if result.Task.Status != domain.TaskStatusDone {
		t.Fatalf("status = %q, want done", result.Task.Status)
	}
	if result.Review.ResolvedFindingIDs == nil || len(result.Review.ResolvedFindingIDs) != 0 {
		t.Fatalf("resolved = %v, want empty non-nil", result.Review.ResolvedFindingIDs)
	}
}
