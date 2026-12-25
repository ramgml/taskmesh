//go:build integration

// Package acceptance contains the end to end scenarios of TaskMesh.
//
// The scenarios use the public services only: they never touch the database
// directly and they never depend on a transport. Every scenario maps to the
// acceptance criteria of the specification.
package acceptance

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
	"github.com/taskmesh/taskmesh/internal/service/locks"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type scenario struct {
	tasks     *tasks.Service
	claims    *claim.Service
	runs      *runs.Service
	commands  *commands.Service
	locks     *locks.Manager
	git       *githandoff.Service
	artifacts *artifacts.Service
	principal *auth.Principal
	harness   *testkit.Harness
}

func newScenario(t *testing.T) *scenario {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()

	store := pgauth.NewStore(h.Pool)
	project, err := store.CreateProject(ctx, "acceptance")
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

	storage, err := artifacts.NewLocalStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	return &scenario{
		tasks:     tasks.NewService(h.Pool),
		claims:    claim.NewService(h.Pool),
		runs:      runs.NewService(h.Pool, runs.DefaultLimits()),
		commands:  commands.NewService(h.Pool),
		locks:     locks.NewManager(h.Pool),
		git:       githandoff.NewService(h.Pool),
		artifacts: artifacts.NewService(h.Pool, storage),
		harness:   h,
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
func (s *scenario) createTask(t *testing.T, req tasks.CreateRequest) domain.Task {
	t.Helper()
	if req.Title == "" {
		req.Title = "task"
	}
	task, err := s.tasks.Create(context.Background(), s.principal, req)
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	return task
}

// ACC-007, ACC-023: the full lifecycle of a task and its dependent.
func TestFullLifecycle(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	dependency := s.createTask(t, tasks.CreateRequest{Title: "first"})
	dependent := s.createTask(t, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})
	if dependent.Status != domain.TaskStatusPending {
		t.Fatalf("dependent status = %q, want pending", dependent.Status)
	}

	claimed, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &dependency.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	if _, err := s.runs.Heartbeat(ctx, s.principal, runs.HeartbeatRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
	}); err != nil {
		t.Fatalf("Heartbeat: %v", err)
	}

	if _, err := s.runs.Progress(ctx, s.principal, runs.ProgressRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		ClientEventID: "progress-1", Message: "working",
	}); err != nil {
		t.Fatalf("Progress: %v", err)
	}

	if _, err := s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	refreshed, err := s.tasks.Get(ctx, s.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusReady {
		t.Fatalf("dependent status = %q, want ready", refreshed.Status)
	}
}

// ACC-003, ACC-004: the claim is atomic and the replay is idempotent.
func TestClaimIsAtomicAndIdempotent(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	task := s.createTask(t, tasks.CreateRequest{Title: "work"})

	request := claim.Request{TaskID: &task.ID, RequestKey: "claim-1"}
	first, err := s.claims.Claim(ctx, s.principal, request)
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	second, err := s.claims.Claim(ctx, s.principal, request)
	if err != nil {
		t.Fatalf("Claim replay: %v", err)
	}
	if first.Run.ID != second.Run.ID {
		t.Fatalf("the replay created a second run: %s", second.Run.ID)
	}
	if first.Run.FencingToken != second.Run.FencingToken {
		t.Fatalf("the replay changed the fencing token")
	}

	// A second claim of the same task fails: the task is occupied.
	_, err = s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if domain.CodeOf(err) != domain.CodeTaskNotClaimable {
		t.Fatalf("code = %q, want task_not_claimable", domain.CodeOf(err))
	}
}

// ACC-005, ACC-018: the takeover of an expired run and the failure budget.
func TestTakeoverAndFailureBudget(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	task := s.createTask(t, tasks.CreateRequest{Title: "work", MaxAttempts: 2})

	first, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	_, err = s.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`,
		first.Run.ID)
	if err != nil {
		t.Fatalf("expire run: %v", err)
	}

	second, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Takeover: %v", err)
	}
	if second.Run.FencingToken <= first.Run.FencingToken {
		t.Fatalf("the fencing token must grow: %d", second.Run.FencingToken)
	}
	if second.Task.FailedAttempts != 1 {
		t.Fatalf("failed attempts = %d", second.Task.FailedAttempts)
	}

	// After the takeover the old run loses the ownership.
	_, err = s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: first.Run.ID, FencingToken: first.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	})
	if domain.CodeOf(err) != domain.CodeLeaseLost {
		t.Fatalf("code = %q, want lease_lost", domain.CodeOf(err))
	}

	// The last attempt fails the task.
	if _, err := s.runs.Fail(ctx, s.principal, runs.FailRequest{
		RunID: second.Run.ID, FencingToken: second.Run.FencingToken,
		Error: domain.RunError{Code: "temporary", Message: "flaky", Retryable: true},
	}); err != nil {
		t.Fatalf("Fail: %v", err)
	}

	refreshed, err := s.tasks.Get(ctx, s.principal, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusFailed {
		t.Fatalf("status = %q, want failed", refreshed.Status)
	}
}

// ACC-005: a late completion before the takeover is still allowed.
func TestLateCompleteBeforeTakeover(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	task := s.createTask(t, tasks.CreateRequest{Title: "work"})
	claimed, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	_, err = s.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET lease_expires_at = now() - interval '1 second' WHERE id = $1`,
		claimed.Run.ID)
	if err != nil {
		t.Fatalf("expire run: %v", err)
	}

	// The run is still the current run, so the late completion is allowed.
	result, err := s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	})
	if err != nil {
		t.Fatalf("Late complete: %v", err)
	}
	if result.Status != domain.TaskStatusDone {
		t.Fatalf("status = %q, want done", result.Status)
	}
}

// ACC-009, ACC-010: the workspace and the resource locks.
func TestWorkspaceAndResourceLocks(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	first := s.createTask(t, tasks.CreateRequest{
		Title: "first", WorkspaceMode: domain.WorkspaceModeWrite,
		ExclusiveResources: []string{"deploy:staging"},
	})
	second := s.createTask(t, tasks.CreateRequest{
		Title: "second", WorkspaceMode: domain.WorkspaceModeWrite,
		ExclusiveResources: []string{"deploy:staging"},
	})

	binding := &domain.WorkspaceBinding{HostID: "host", WorkspaceID: "workspace"}
	claimed, err := s.claims.Claim(ctx, s.principal,
		claim.Request{TaskID: &first.ID, Workspace: binding})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	_, err = s.claims.Claim(ctx, s.principal,
		claim.Request{TaskID: &second.ID, Workspace: binding})
	if domain.CodeOf(err) != domain.CodeWorkspaceBusy {
		t.Fatalf("code = %q, want workspace_busy", domain.CodeOf(err))
	}

	// The locks are released with the terminal transition.
	if _, err := s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	_, err = s.claims.Claim(ctx, s.principal,
		claim.Request{TaskID: &second.ID, Workspace: binding})
	if err != nil {
		t.Fatalf("the locks must be released: %v", err)
	}
}

// ACC-016: the rework after a changes requested review.
func TestReworkAfterChangesRequested(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	task := s.createTask(t, tasks.CreateRequest{
		Title: "reviewed", ReviewPolicy: domain.ReviewPolicyRequired,
	})

	claimed, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	current, err := s.tasks.Get(ctx, s.principal, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if current.Revision != 3 || current.ContentRevision != 1 {
		t.Fatalf("after complete revision/content = %d/%d, want 3/1",
			current.Revision, current.ContentRevision)
	}
	firstReview, err := s.commands.Review(ctx, s.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: claimed.Run.ID, TaskRevision: current.ContentRevision,
		Decision: domain.ReviewDecisionChangesRequested,
		Findings: []domain.ReviewFinding{{
			ID: domain.NewReviewFindingID(), Severity: "major",
			Body: "the parser drops the last token", Required: true,
		}},
	})
	if err != nil {
		t.Fatalf("Review: %v", err)
	}
	if firstReview.Review.TaskRevision != 1 || firstReview.Review.ContentRevision != 1 {
		t.Fatalf("review task_revision/content_revision = %d/%d, want 1/1",
			firstReview.Review.TaskRevision, firstReview.Review.ContentRevision)
	}
	if firstReview.Task.Revision != 4 || firstReview.Task.ContentRevision != 1 {
		t.Fatalf("after changes_requested revision/content = %d/%d, want 4/1",
			firstReview.Task.Revision, firstReview.Task.ContentRevision)
	}

	rework, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Rework claim: %v", err)
	}
	if rework.Run.ContinuationOf == nil || *rework.Run.ContinuationOf != claimed.Run.ID {
		t.Fatalf("continuation of = %v", rework.Run.ContinuationOf)
	}
	if rework.Task.FailedAttempts != 0 {
		t.Fatalf("the rework must not consume the budget: %d", rework.Task.FailedAttempts)
	}
	if rework.Run.TaskRevision != firstReview.Review.TaskRevision ||
		rework.Run.TaskSnapshot.ContentRevision != firstReview.Review.TaskRevision {
		t.Fatalf("rework run content token = %d/%d, want reviewed content %d",
			rework.Run.TaskRevision, rework.Run.TaskSnapshot.ContentRevision,
			firstReview.Review.TaskRevision)
	}
	if rework.Task.Revision != 5 || rework.Task.ContentRevision != 1 {
		t.Fatalf("after rework claim revision/content = %d/%d, want 5/1",
			rework.Task.Revision, rework.Task.ContentRevision)
	}

	if _, err := s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: rework.Run.ID, FencingToken: rework.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	current, err = s.tasks.Get(ctx, s.principal, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if current.Revision != 6 || current.ContentRevision != 1 {
		t.Fatalf("after rework complete revision/content = %d/%d, want 6/1",
			current.Revision, current.ContentRevision)
	}
	approved, err := s.commands.Review(ctx, s.principal, commands.ReviewRequest{
		TaskID: task.ID, RunID: rework.Run.ID, TaskRevision: current.ContentRevision,
		Decision: domain.ReviewDecisionApproved,
	})
	if err != nil {
		t.Fatalf("Approve: %v", err)
	}
	if approved.Review.TaskRevision != 1 || approved.Review.ContentRevision != 1 ||
		approved.Task.Revision != 7 || approved.Task.ContentRevision != 1 {
		t.Fatalf("approve review/task revisions = review %d/%d, task %d/%d, want content 1 and lifecycle 7",
			approved.Review.TaskRevision, approved.Review.ContentRevision,
			approved.Task.Revision, approved.Task.ContentRevision)
	}

	final, err := s.tasks.Get(ctx, s.principal, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if final.Status != domain.TaskStatusDone {
		t.Fatalf("status = %q, want done", final.Status)
	}
}

// ACC-024, ACC-025: the Git handoff of a task with a dependency.
func TestGitHandoffWithDependency(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	profileID := domain.NewGitProfileID()
	_, err := s.harness.Pool.Exec(ctx,
		`INSERT INTO project_git_profiles (id, project_id, name, source_remote,
		    result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, 'default', 'git@example.com:src.git',
		    'git@example.com:res.git', 'main', 'refs/heads/taskmesh/', ARRAY['example.com'])`,
		profileID, s.principal.ProjectID)
	if err != nil {
		t.Fatalf("insert profile: %v", err)
	}

	dependency := s.createTask(t, tasks.CreateRequest{Title: "first", GitProfileID: &profileID})
	dependencyClaim, err := s.claims.Claim(ctx, s.principal,
		claim.Request{TaskID: &dependency.ID})
	if err != nil {
		t.Fatalf("Claim dependency: %v", err)
	}

	const head = "0123456789abcdef0123456789abcdef01234567"
	if _, err := s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: dependencyClaim.Run.ID, FencingToken: dependencyClaim.Run.FencingToken,
		Result: domain.RunResult{
			Outcome: "success",
			Git: &domain.GitResult{
				Kind: "git", Delivery: domain.GitDeliveryRemote,
				GitProfileID: profileID,
				BaseCommit:   dependencyClaim.Handoff.BaseCommit,
				HeadCommit:   head,
				ResultRef:    dependencyClaim.Handoff.ResultRef,
				TargetBranch: "main",
				Verification: domain.VerificationSelfReported,
			},
		},
	}); err != nil {
		t.Fatalf("Complete dependency: %v", err)
	}

	dependent := s.createTask(t, tasks.CreateRequest{
		Title: "second", GitProfileID: &profileID,
		DependsOn: []domain.TaskID{dependency.ID},
	})
	dependentClaim, err := s.claims.Claim(ctx, s.principal,
		claim.Request{TaskID: &dependent.ID})
	if err != nil {
		t.Fatalf("Claim dependent: %v", err)
	}

	// The head of the dependency is the base of the dependent.
	if dependentClaim.Handoff.BaseCommit != head {
		t.Fatalf("base commit = %q, want %q",
			dependentClaim.Handoff.BaseCommit, head)
	}
	// Every run gets its own result ref.
	if dependentClaim.Handoff.ResultRef == dependencyClaim.Handoff.ResultRef {
		t.Fatal("the result refs must differ")
	}
	if dependentClaim.Handoff.ResultRef !=
		domain.DefaultResultRefPrefix+string(dependent.ID)+"/"+
			string(dependentClaim.Run.ID) {
		t.Fatalf("result ref = %q", dependentClaim.Handoff.ResultRef)
	}
}

// ACC-020: the artifact content and its checksum.
func TestArtifactLifecycle(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	task := s.createTask(t, tasks.CreateRequest{Title: "work"})
	claimed, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	content := []byte("the report of the run")
	artifact, err := s.artifacts.Create(ctx, s.principal, artifacts.CreateRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Name: "report.txt", MediaType: "text/plain",
		Content:    bytes.NewReader(content),
		RequestKey: domain.RequestKey("artifact-lifecycle"),
	})
	if err != nil {
		t.Fatalf("Create artifact: %v", err)
	}
	if artifact.Size != int64(len(content)) {
		t.Fatalf("size = %d", artifact.Size)
	}

	finalized, err := s.artifacts.Finalize(ctx, s.principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID, SHA256: artifact.SHA256,
	})
	if err != nil {
		t.Fatalf("Finalize: %v", err)
	}
	if finalized.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q", finalized.State)
	}

	_, reader, err := s.artifacts.Get(ctx, s.principal, artifact.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	defer func() { _ = reader.Close() }()

	buffer := make([]byte, len(content))
	if _, err := reader.Read(buffer); err != nil {
		t.Fatalf("read content: %v", err)
	}
	if !bytes.Equal(buffer, content) {
		t.Fatalf("content = %q", buffer)
	}
}

// ACC-019: the recovery of a blocked task.
func TestRecoveryOfABlockedTask(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	task := s.createTask(t, tasks.CreateRequest{Title: "work"})
	claimed, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if _, err := s.runs.Block(ctx, s.principal, runs.BlockRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Reason: "need a decision",
	}); err != nil {
		t.Fatalf("Block: %v", err)
	}

	resolved, err := s.commands.Resolve(ctx, s.principal, commands.ResolveRequest{
		TaskID: task.ID, Decision: "continue with the second option",
	})
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}
	if resolved.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", resolved.Status)
	}

	again, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim after resolve: %v", err)
	}
	if again.Run.Attempt != 1 {
		t.Fatalf("attempt = %d, want 1", again.Run.Attempt)
	}
}

// ACC-022, ACC-023: the list and the diagnostics of the tasks.
func TestListAndDiagnostics(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	dependency := s.createTask(t, tasks.CreateRequest{Title: "first"})
	dependent := s.createTask(t, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})

	list, _, err := s.tasks.List(ctx, s.principal, tasks.ListFilter{
		Statuses: []domain.TaskStatus{domain.TaskStatusPending},
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 1 || list[0].ID != dependent.ID {
		t.Fatalf("pending tasks = %v", list)
	}

	diagnostics, err := s.tasks.Diagnostics(ctx, s.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if diagnostics.Ready {
		t.Fatal("the task must not be ready")
	}
	if len(diagnostics.BlockedBy) != 1 || diagnostics.BlockedBy[0] != dependency.ID {
		t.Fatalf("blocked by = %v", diagnostics.BlockedBy)
	}
}

// ACC-011: the optimistic revision control of a task.
func TestRevisionConflict(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	task := s.createTask(t, tasks.CreateRequest{Title: "work"})
	title := "changed"

	updated, err := s.tasks.Update(ctx, s.principal, tasks.UpdateRequest{
		TaskID: task.ID, ExpectedRevision: task.Revision, Title: &title,
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if updated.Revision != task.Revision+1 || updated.ContentRevision != task.ContentRevision+1 {
		t.Fatalf("revision/content = %d/%d, want %d/%d",
			updated.Revision, updated.ContentRevision,
			task.Revision+1, task.ContentRevision+1)
	}

	_, err = s.tasks.Update(ctx, s.principal, tasks.UpdateRequest{
		TaskID: task.ID, ExpectedRevision: task.Revision, Title: &title,
	})
	if domain.CodeOf(err) != domain.CodeRevisionConflict {
		t.Fatalf("code = %q, want revision_conflict", domain.CodeOf(err))
	}
}

// ACC-013: the events of a task are cursor compatible.
func TestEventsAreCursorCompatible(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	task := s.createTask(t, tasks.CreateRequest{Title: "work"})
	claimed, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	for i := 0; i < 3; i++ {
		if _, err := s.runs.Progress(ctx, s.principal, runs.ProgressRequest{
			RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
			ClientEventID: "progress-" + string(rune('a'+i)),
		}); err != nil {
			t.Fatalf("Progress: %v", err)
		}
	}

	events, err := s.runs.Events(ctx, s.principal, eventstore.Filter{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Events: %v", err)
	}
	if len(events) < 4 {
		t.Fatalf("events = %d", len(events))
	}
	for i := 1; i < len(events); i++ {
		if events[i].Cursor <= events[i-1].Cursor {
			t.Fatal("the cursors must increase")
		}
	}
}

// ensure the time import stays used by the helpers of the package.
var _ = time.Second
