//go:build integration

package claim_test

import (
	"context"
	"sync"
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
	service   *claim.Service
	tasks     *tasks.Service
	runs      *runs.Service
	commands  *commands.Service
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
		Scopes:       []domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksCreate, domain.ScopeTasksExecute, domain.ScopeReview},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
		TokenHash:    "hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	return &fixture{
		service:  claim.NewService(h.Pool),
		tasks:    tasks.NewService(h.Pool),
		runs:     runs.NewService(h.Pool, runs.DefaultLimits()),
		commands: commands.NewService(h.Pool),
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

// createAgent stores an additional agent of the project.
func (f *fixture) createAgent(t *testing.T, name string) domain.AgentID {
	t.Helper()
	store := pgauth.NewStore(f.harness.Pool)
	agent, err := store.CreateAgent(context.Background(), domain.Agent{
		ProjectID: f.principal.ProjectID,
		Name:      name,
		Scopes:    []domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksExecute},
		TokenHash: name + "-hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	return agent.ID
}

// principalWithCapabilities stores an agent with the given capabilities
// and returns its principal.
func (f *fixture) principalWithCapabilities(t *testing.T, name string,
	capabilities []domain.Capability) *auth.Principal {
	t.Helper()
	store := pgauth.NewStore(f.harness.Pool)
	agent, err := store.CreateAgent(context.Background(), domain.Agent{
		ProjectID:    f.principal.ProjectID,
		Name:         name,
		Scopes:       []domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksExecute},
		Capabilities: capabilities,
		TokenHash:    name + "-hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent %s: %v", name, err)
	}
	return &auth.Principal{
		AgentID:      agent.ID,
		ProjectID:    agent.ProjectID,
		Name:         agent.Name,
		Scopes:       agent.Scopes,
		Capabilities: agent.Capabilities,
	}
}

// createTask stores a task through the task service.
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

// setupChangesRequested drives a task through claim, completion and a
// changes-requested review, so the next claim is a rework claim. It
// returns the task, the reviewed run and the stored review.
func (f *fixture) setupChangesRequested(t *testing.T,
	findings []domain.ReviewFinding) (domain.Task, domain.Run, domain.Review) {

	t.Helper()
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "reviewed", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	first, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if first.Continuation != nil {
		t.Fatalf("ordinary claim must not carry a continuation: %+v", first.Continuation)
	}
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: first.Run.ID, FencingToken: first.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	reviewed, err := f.commands.Review(ctx, f.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: first.Run.ID, TaskRevision: first.Run.TaskRevision,
		Decision: domain.ReviewDecisionChangesRequested,
		Summary:  "fix it", Findings: findings,
	})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	return task, *first.Run, reviewed.Review
}

// countRuns returns the number of runs stored for a task.
func (f *fixture) countRuns(t *testing.T, taskID domain.TaskID) int {
	t.Helper()
	var count int
	if err := f.harness.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM task_runs WHERE task_id = $1`, taskID).Scan(&count); err != nil {
		t.Fatalf("count runs: %v", err)
	}
	return count
}

// assertContinuation verifies the FIND-004 block of a rework claim
// result against the requesting review. The setup is a non-Git result,
// so the head commit must be an explicit null.
func assertContinuation(t *testing.T, result claim.Result,
	firstRun domain.Run, review domain.Review) {

	t.Helper()
	if result.Continuation == nil {
		t.Fatal("the rework claim must carry a continuation block")
	}
	block := result.Continuation
	if block.ReviewID != review.ID {
		t.Fatalf("review_id = %s, want %s", block.ReviewID, review.ID)
	}
	if block.ContinuationOf != firstRun.ID {
		t.Fatalf("continuation_of = %s, want %s", block.ContinuationOf, firstRun.ID)
	}
	if block.TaskRevision != review.TaskRevision {
		t.Fatalf("task_revision = %d, want Review.task_revision %d",
			block.TaskRevision, review.TaskRevision)
	}
	if block.ContentRevision != review.TaskRevision {
		t.Fatalf("content_revision = %d, want Review.task_revision %d",
			block.ContentRevision, review.TaskRevision)
	}
	if block.HeadCommit != nil {
		t.Fatalf("head_commit = %q, want null for a non-Git review", *block.HeadCommit)
	}
	if block.Summary != review.Summary {
		t.Fatalf("summary = %q, want %q", block.Summary, review.Summary)
	}
	if block.Findings == nil {
		t.Fatal("findings must be a non-nil slice")
	}
	if len(block.Findings) != len(review.Findings) {
		t.Fatalf("findings = %d, want %d", len(block.Findings), len(review.Findings))
	}
	for _, want := range review.Findings {
		found := false
		for _, got := range block.Findings {
			if got.ID == want.ID && got.Body == want.Body && got.Severity == want.Severity {
				found = true
			}
		}
		if !found {
			t.Fatalf("finding %s (%q) missing from continuation findings %+v",
				want.ID, want.Body, block.Findings)
		}
	}
	if result.Run.ContinuationOf == nil || *result.Run.ContinuationOf != firstRun.ID {
		t.Fatalf("run continuation_of = %v, want %s", result.Run.ContinuationOf, firstRun.ID)
	}
	if result.Run.ReviewID == nil || *result.Run.ReviewID != review.ID {
		t.Fatalf("run review_id = %v, want %s", result.Run.ReviewID, review.ID)
	}
}

func TestClaimAllocatesRunAndFencingToken(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})

	result, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if !result.Claimed {
		t.Fatal("the task must be claimed")
	}
	if result.Run.Status != domain.RunStatusActive {
		t.Fatalf("run status = %q", result.Run.Status)
	}
	if result.Run.FencingToken != 1 {
		t.Fatalf("fencing token = %d", result.Run.FencingToken)
	}
	if result.Run.Attempt != 1 {
		t.Fatalf("attempt = %d", result.Run.Attempt)
	}
	if result.Task.Status != domain.TaskStatusRunning {
		t.Fatalf("task status = %q", result.Task.Status)
	}
	if result.Task.CurrentRunID == nil || *result.Task.CurrentRunID != result.Run.ID {
		t.Fatalf("current run = %v", result.Task.CurrentRunID)
	}
	if result.Run.LeaseExpiresAt.Before(time.Now()) {
		t.Fatal("the lease must be in the future")
	}
	if result.Continuation != nil {
		t.Fatalf("ordinary claim must not carry a continuation: %+v", result.Continuation)
	}
}

func TestConcurrentClaimsProduceOneActiveRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})

	const workers = 50
	var wg sync.WaitGroup
	results := make(chan claim.Result, workers)
	errs := make(chan error, workers)
	start := make(chan struct{})

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			result, err := f.service.Claim(ctx, f.principal,
				claim.Request{TaskID: &task.ID})
			if err != nil {
				errs <- err
				return
			}
			results <- result
		}()
	}
	close(start)
	wg.Wait()
	close(results)
	close(errs)

	claimed := 0
	for result := range results {
		if result.Claimed {
			claimed++
		}
	}
	if claimed != 1 {
		t.Fatalf("claimed = %d, want 1", claimed)
	}
	for err := range errs {
		if domain.CodeOf(err) != domain.CodeTaskNotClaimable {
			t.Fatalf("unexpected error: %v", err)
		}
	}
}

func TestClaimReplayReturnsTheSameRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})

	req := claim.Request{TaskID: &task.ID, RequestKey: "claim-1"}
	first, err := f.service.Claim(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	second, err := f.service.Claim(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Claim replay: %v", err)
	}
	if first.Run.ID != second.Run.ID {
		t.Fatalf("replay run = %s, want %s", second.Run.ID, first.Run.ID)
	}
	if first.Run.FencingToken != second.Run.FencingToken {
		t.Fatalf("replay fencing token = %d", second.Run.FencingToken)
	}
	// LeaseExpiresAt is an instant, not a location. The first response is
	// built from the value scanned by pgx (time.Local), while the replay is
	// decoded from the stored JSON response, whose location depends on the
	// process time zone. Comparing time.Time values with == would therefore
	// compare locations as well and fail when TZ=UTC.
	if !first.Run.LeaseExpiresAt.Equal(second.Run.LeaseExpiresAt) {
		t.Fatalf("replay lease = %v, want %v",
			second.Run.LeaseExpiresAt, first.Run.LeaseExpiresAt)
	}
}

func TestClaimWithSameKeyAndDifferentPayloadConflicts(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work"})
	other := f.createTask(t, tasks.CreateRequest{Title: "other"})

	if _, err := f.service.Claim(ctx, f.principal,
		claim.Request{TaskID: &task.ID, RequestKey: "claim-1"}); err != nil {
		t.Fatalf("Claim: %v", err)
	}
	_, err := f.service.Claim(ctx, f.principal,
		claim.Request{TaskID: &other.ID, RequestKey: "claim-1"})
	if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
	}
}

func TestClaimRequiresFinishedDependencies(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency := f.createTask(t, tasks.CreateRequest{Title: "dependency"})
	task := f.createTask(t, tasks.CreateRequest{
		Title: "work", DependsOn: []domain.TaskID{dependency.ID},
	})

	_, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeDependenciesUnsat {
		t.Fatalf("code = %q, want dependencies_unsatisfied", domain.CodeOf(err))
	}
}

func TestClaimOfManagedTaskRequiresManagedCapability(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title:                "managed",
		ExecutionPolicy:      domain.ExecutionPolicyManaged,
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution},
	})

	_, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeManagedExecutionReq {
		t.Fatalf("code = %q, want managed_execution_required", domain.CodeOf(err))
	}
}

func TestClaimRequiresCapability(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title:                "special",
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution},
	})

	_, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeCapabilityMismatch {
		t.Fatalf("code = %q, want capability_mismatch", domain.CodeOf(err))
	}
}

func TestClaimRespectsOriginalOnly(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	other := f.createAgent(t, "other")
	task := f.createTask(t, tasks.CreateRequest{
		Title:            "restricted",
		AssignmentPolicy: domain.AssignmentPolicyOriginalOnly,
		PreferredAgentID: &other,
	})

	_, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeAssignmentRestricted {
		t.Fatalf("code = %q, want assignment_restricted", domain.CodeOf(err))
	}
}

func TestClaimAllowsOtherAgentAfterPreferenceDeadline(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	other := f.createAgent(t, "other")
	past := time.Now().UTC().Add(-time.Hour)
	task := f.createTask(t, tasks.CreateRequest{
		Title:            "preferred",
		AssignmentPolicy: domain.AssignmentPolicyPreferOriginal,
		PreferredAgentID: &other,
		PreferredUntil:   &past,
	})

	result, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if !result.Claimed {
		t.Fatal("the task must be claimed after the deadline")
	}
}

func TestClaimRejectsOtherAgentDuringPreference(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	other := f.createAgent(t, "other")
	future := time.Now().UTC().Add(time.Hour)
	task := f.createTask(t, tasks.CreateRequest{
		Title:            "preferred",
		AssignmentPolicy: domain.AssignmentPolicyPreferOriginal,
		PreferredAgentID: &other,
		PreferredUntil:   &future,
	})

	_, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeAssignmentRestricted {
		t.Fatalf("code = %q, want assignment_restricted", domain.CodeOf(err))
	}
}

func TestTakeoverOfExpiredRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work", MaxAttempts: 3})

	first, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	// The lease of the first run expires.
	_, err = f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`,
		first.Run.ID)
	if err != nil {
		t.Fatalf("expire run: %v", err)
	}

	second, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Takeover claim: %v", err)
	}
	if second.Run.ID == first.Run.ID {
		t.Fatal("the takeover must allocate a new run")
	}
	if second.Run.FencingToken <= first.Run.FencingToken {
		t.Fatalf("fencing token = %d, want more than %d",
			second.Run.FencingToken, first.Run.FencingToken)
	}
	if second.Run.Attempt != 2 {
		t.Fatalf("attempt = %d, want 2", second.Run.Attempt)
	}
	if second.Task.FailedAttempts != 1 {
		t.Fatalf("failed attempts = %d", second.Task.FailedAttempts)
	}

	var status string
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT status FROM task_runs WHERE id = $1`, first.Run.ID).Scan(&status); err != nil {
		t.Fatalf("read run status: %v", err)
	}
	if status != string(domain.RunStatusExpired) {
		t.Fatalf("old run status = %q, want expired", status)
	}
}

func TestExpiredBudgetFailsTheTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{Title: "work", MaxAttempts: 1})

	first, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	_, err = f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`,
		first.Run.ID)
	if err != nil {
		t.Fatalf("expire run: %v", err)
	}

	_, err = f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeAttemptsExhausted {
		t.Fatalf("code = %q, want attempts_exhausted", domain.CodeOf(err))
	}

	refreshed, err := f.tasks.Get(ctx, f.principal, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusFailed {
		t.Fatalf("status = %q, want failed", refreshed.Status)
	}
}

func TestClaimNextSkipsIncompatibleCandidates(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	f.createTask(t, tasks.CreateRequest{
		Title:                "managed",
		ExecutionPolicy:      domain.ExecutionPolicyManaged,
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution},
	})
	available := f.createTask(t, tasks.CreateRequest{Title: "available"})

	result, err := f.service.ClaimNext(ctx, f.principal, claim.Request{})
	if err != nil {
		t.Fatalf("ClaimNext: %v", err)
	}
	if !result.Claimed {
		t.Fatalf("the available task must be claimed: %s", result.Reason)
	}
	if result.Task.ID != available.ID {
		t.Fatalf("claimed task = %s, want %s", result.Task.ID, available.ID)
	}
}

// TestClaimNextRoleCapabilities verifies that a role capability routes a
// task to the runner that holds the role: a worker must not claim a tester
// task and vice versa, while the holder of the role claims its own task.
func TestClaimNextRoleCapabilities(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	// The fixture principal holds only http. Give it the worker role in a
	// second principal built from a dedicated agent, and a tester agent
	// with the tester role: the store keeps capabilities per agent.
	workerPrincipal := f.principalWithCapabilities(t, "role-worker",
		[]domain.Capability{domain.CapabilityManagedExecution, domain.CapabilityWorker})
	testerPrincipal := f.principalWithCapabilities(t, "role-tester",
		[]domain.Capability{domain.CapabilityManagedExecution, domain.CapabilityTester})

	testerTask := f.createTask(t, tasks.CreateRequest{
		Title:                "verify",
		ExecutionPolicy:      domain.ExecutionPolicyManaged,
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution, domain.CapabilityTester},
	})
	workerTask := f.createTask(t, tasks.CreateRequest{
		Title:                "implement",
		ExecutionPolicy:      domain.ExecutionPolicyManaged,
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution, domain.CapabilityWorker},
	})

	// The worker takes its own task, not the tester task.
	result, err := f.service.ClaimNext(ctx, workerPrincipal, claim.Request{
		ExecutionPolicies:    []domain.ExecutionPolicy{domain.ExecutionPolicyManaged},
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution, domain.CapabilityWorker},
	})
	if err != nil {
		t.Fatalf("worker ClaimNext: %v", err)
	}
	if !result.Claimed || result.Task.ID != workerTask.ID {
		t.Fatalf("worker must claim the worker task, got claimed=%v task=%v reason=%s", result.Claimed, result.Task, result.Reason)
	}

	// The tester takes its own task, not a worker one (already claimed).
	result, err = f.service.ClaimNext(ctx, testerPrincipal, claim.Request{
		ExecutionPolicies:    []domain.ExecutionPolicy{domain.ExecutionPolicyManaged},
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution, domain.CapabilityTester},
	})
	if err != nil {
		t.Fatalf("tester ClaimNext: %v", err)
	}
	if !result.Claimed || result.Task.ID != testerTask.ID {
		t.Fatalf("tester must claim the tester task, got claimed=%v task=%v reason=%s", result.Claimed, result.Task, result.Reason)
	}
}

func TestClaimNextWithoutCandidatesIsNotAnError(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	result, err := f.service.ClaimNext(ctx, f.principal, claim.Request{})
	if err != nil {
		t.Fatalf("ClaimNext: %v", err)
	}
	if result.Claimed {
		t.Fatal("no task must be claimed")
	}
	if result.Reason != claim.ReasonNoTaskAvailable {
		t.Fatalf("reason = %q", result.Reason)
	}
}

func TestClaimRequiresWorkspaceBinding(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "with workspace", WorkspaceMode: domain.WorkspaceModeWrite,
	})

	_, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeWorkspaceRequired {
		t.Fatalf("code = %q, want workspace_required", domain.CodeOf(err))
	}
}

func TestClaimAcquiresWorkspaceLock(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, tasks.CreateRequest{
		Title: "with workspace", WorkspaceMode: domain.WorkspaceModeWrite,
	})

	result, err := f.service.Claim(ctx, f.principal, claim.Request{
		TaskID: &task.ID,
		Workspace: &domain.WorkspaceBinding{
			HostID: "host", WorkspaceID: "workspace",
		},
	})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	var count int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM workspace_locks WHERE run_id = $1 AND released_at IS NULL`,
		result.Run.ID).Scan(&count); err != nil {
		t.Fatalf("count locks: %v", err)
	}
	if count != 1 {
		t.Fatalf("workspace locks = %d, want 1", count)
	}
}

func TestClaimOfGitTaskAllocatesResultRef(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	profileID := domain.NewGitProfileID()
	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO project_git_profiles (id, project_id, name, source_remote,
		    result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, 'default', 'git@example.com:src.git',
		    'git@example.com:res.git', 'main', 'refs/heads/taskmesh/', ARRAY['example.com'])`,
		profileID, f.principal.ProjectID)
	if err != nil {
		t.Fatalf("insert profile: %v", err)
	}

	task := f.createTask(t, tasks.CreateRequest{
		Title: "with git", GitProfileID: &profileID,
	})

	result, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if result.Handoff == nil {
		t.Fatal("the handoff must be prepared")
	}
	expected := domain.DefaultResultRefPrefix + string(task.ID) + "/" + string(result.Run.ID)
	if result.Handoff.ResultRef != expected {
		t.Fatalf("result ref = %q, want %q", result.Handoff.ResultRef, expected)
	}
}

func TestClaimOfBusyWorkspaceFails(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first := f.createTask(t, tasks.CreateRequest{
		Title: "first", WorkspaceMode: domain.WorkspaceModeWrite,
	})
	second := f.createTask(t, tasks.CreateRequest{
		Title: "second", WorkspaceMode: domain.WorkspaceModeWrite,
	})

	binding := &domain.WorkspaceBinding{HostID: "host", WorkspaceID: "workspace"}
	if _, err := f.service.Claim(ctx, f.principal,
		claim.Request{TaskID: &first.ID, Workspace: binding}); err != nil {
		t.Fatalf("Claim first: %v", err)
	}

	_, err := f.service.Claim(ctx, f.principal,
		claim.Request{TaskID: &second.ID, Workspace: binding})
	if domain.CodeOf(err) != domain.CodeWorkspaceBusy {
		t.Fatalf("code = %q, want workspace_busy", domain.CodeOf(err))
	}
}

func TestClaimOfBusyResourceFails(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first := f.createTask(t, tasks.CreateRequest{
		Title: "first", ExclusiveResources: []string{"deploy:staging"},
	})
	second := f.createTask(t, tasks.CreateRequest{
		Title: "second", ExclusiveResources: []string{"deploy:staging"},
	})

	if _, err := f.service.Claim(ctx, f.principal,
		claim.Request{TaskID: &first.ID}); err != nil {
		t.Fatalf("Claim first: %v", err)
	}
	_, err := f.service.Claim(ctx, f.principal, claim.Request{TaskID: &second.ID})
	if domain.CodeOf(err) != domain.CodeResourceBusy {
		t.Fatalf("code = %q, want resource_busy", domain.CodeOf(err))
	}
}

func TestClaimRespectsTheExecutionPolicyFilter(t *testing.T) {
	s := newFixture(t)
	ctx := context.Background()

	// The managed runner holds the capability of a managed execution.
	s.principal.Capabilities = append(s.principal.Capabilities,
		domain.CapabilityManagedExecution)

	managed := s.createTask(t, tasks.CreateRequest{
		Title: "managed", ExecutionPolicy: domain.ExecutionPolicyManaged,
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution},
	})
	universal := s.createTask(t, tasks.CreateRequest{Title: "universal"})

	// The managed runner asks for the managed tasks only.
	result, err := s.service.ClaimNext(ctx, s.principal, claim.Request{
		ExecutionPolicies: []domain.ExecutionPolicy{domain.ExecutionPolicyManaged},
	})
	if err != nil {
		t.Fatalf("ClaimNext: %v", err)
	}
	if !result.Claimed {
		t.Fatalf("the managed task must be claimed: %s", result.Reason)
	}
	if result.Task.ID != managed.ID {
		t.Fatalf("claimed task = %s, want %s", result.Task.ID, managed.ID)
	}

	// The universal task stays in the queue.
	refreshed, err := s.tasks.Get(ctx, s.principal, universal.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", refreshed.Status)
	}
}

func TestClaimAfterChangesRequestedReturnsContinuation(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	finding := domain.ReviewFinding{
		ID: domain.NewReviewFindingID(), Severity: "major",
		Path: "main.go", Line: 7, Body: "fix the bug", Required: true,
	}
	task, firstRun, review := f.setupChangesRequested(t,
		[]domain.ReviewFinding{finding})

	req := claim.Request{TaskID: &task.ID, RequestKey: "rework-claim-1"}
	result, err := f.service.Claim(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if !result.Claimed {
		t.Fatal("the rework task must be claimed")
	}
	assertContinuation(t, result, firstRun, review)

	// A replay with the same key returns the stored block (including
	// findings) and does not allocate a second rework run.
	replayed, err := f.service.Claim(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Claim replay: %v", err)
	}
	if replayed.Run.ID != result.Run.ID {
		t.Fatalf("replay run = %s, want %s", replayed.Run.ID, result.Run.ID)
	}
	assertContinuation(t, replayed, firstRun, review)
	if got := f.countRuns(t, task.ID); got != 2 {
		t.Fatalf("runs = %d, want 2 (reviewed run + one rework run)", got)
	}
}

func TestClaimNextAfterChangesRequestedReturnsContinuation(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	findings := []domain.ReviewFinding{
		{ID: domain.NewReviewFindingID(), Severity: "major", Body: "fix the bug", Required: true},
		{ID: domain.NewReviewFindingID(), Severity: "minor", Body: "rename the helper"},
	}
	task, firstRun, review := f.setupChangesRequested(t, findings)

	req := claim.Request{RequestKey: "rework-claim-next-1"}
	result, err := f.service.ClaimNext(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("ClaimNext: %v", err)
	}
	if !result.Claimed {
		t.Fatalf("the rework task must be claimed: %s", result.Reason)
	}
	if result.Task.ID != task.ID {
		t.Fatalf("claimed task = %s, want %s", result.Task.ID, task.ID)
	}
	assertContinuation(t, result, firstRun, review)

	// A replay with the same key returns the stored block and does not
	// allocate a second rework run.
	replayed, err := f.service.ClaimNext(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("ClaimNext replay: %v", err)
	}
	if replayed.Run.ID != result.Run.ID {
		t.Fatalf("replay run = %s, want %s", replayed.Run.ID, result.Run.ID)
	}
	assertContinuation(t, replayed, firstRun, review)
	if got := f.countRuns(t, task.ID); got != 2 {
		t.Fatalf("runs = %d, want 2 (reviewed run + one rework run)", got)
	}
}
