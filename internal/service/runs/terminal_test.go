//go:build integration

package runs_test

import (
	"context"
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
)

func TestCompleteMovesTaskToDone(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	result, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success", Summary: "done"},
	})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if result.Status != domain.TaskStatusDone {
		t.Fatalf("status = %q, want done", result.Status)
	}
	if result.Run.Status != domain.RunStatusSucceeded {
		t.Fatalf("run status = %q", result.Run.Status)
	}
	if result.Task.CurrentRunID != nil {
		t.Fatalf("current run = %v", result.Task.CurrentRunID)
	}
}

func TestCompleteMovesTaskToReview(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "reviewed", ReviewPolicy: domain.ReviewPolicyRequired,
	})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	claimed, err := f.claims.Claim(ctx, f.principal, claimRequest(task.ID))
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	result, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	})
	if err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if result.Status != domain.TaskStatusReview {
		t.Fatalf("status = %q, want review", result.Status)
	}
}

func TestCompleteReleasesTheLocks(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "with workspace", WorkspaceMode: domain.WorkspaceModeWrite,
	})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	claimed, err := f.claims.Claim(ctx, f.principal, claim.Request{
		TaskID: &task.ID,
		Workspace: &domain.WorkspaceBinding{
			HostID: "host", WorkspaceID: "workspace",
		},
	})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	var count int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM workspace_locks WHERE run_id = $1 AND released_at IS NULL`,
		claimed.Run.ID).Scan(&count); err != nil {
		t.Fatalf("count locks: %v", err)
	}
	if count != 0 {
		t.Fatalf("active locks = %d, want 0", count)
	}
}

func TestCompleteReplayDoesNotCreateNewEvents(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	req := runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result:     domain.RunResult{Outcome: "success"},
		RequestKey: "complete-1",
	}
	if _, err := f.runs.Complete(ctx, f.principal, req); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	before := f.countEvents(t, run.TaskID)

	replay, err := f.runs.Complete(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Complete replay: %v", err)
	}
	if replay.Run.Status != domain.RunStatusSucceeded {
		t.Fatalf("run status = %q", replay.Run.Status)
	}
	after := f.countEvents(t, run.TaskID)
	if before != after {
		t.Fatalf("the replay created events: %d != %d", after, before)
	}
}

func TestCompleteAfterTakeoverIsRejected(t *testing.T) {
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
	if _, err := f.claims.Claim(ctx, f.principal, claimRequest(task.ID)); err != nil {
		t.Fatalf("Takeover: %v", err)
	}

	_, err = f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	})
	if domain.CodeOf(err) != domain.CodeLeaseLost {
		t.Fatalf("code = %q, want lease_lost", domain.CodeOf(err))
	}
}

func TestCompleteRejectsUnfinalizedArtifact(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	artifactID := domain.NewArtifactID()
	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO artifacts (id, run_id, project_id, name, media_type, size, sha256, state)
		 VALUES ($1, $2, $3, 'log', 'text/plain', 10, 'abc', 'staged')`,
		artifactID, run.ID, f.principal.ProjectID)
	if err != nil {
		t.Fatalf("insert artifact: %v", err)
	}

	_, err = f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{
			Outcome: "success",
			Artifacts: []domain.ArtifactRef{{
				ArtifactID: artifactID, RunID: run.ID,
				Name: "log", MediaType: "text/plain", Size: 10, SHA256: "abc",
			}},
		},
	})
	if domain.CodeOf(err) != domain.CodeArtifactNotFinalized {
		t.Fatalf("code = %q, want artifact_not_finalized", domain.CodeOf(err))
	}
}

func TestCompleteRejectsArtifactOfAnotherRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	otherTask, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{Title: "other"})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	other := f.claimTaskFor(t, otherTask.ID)

	artifactID := domain.NewArtifactID()
	_, err = f.harness.Pool.Exec(ctx,
		`INSERT INTO artifacts (id, run_id, project_id, name, media_type, size, sha256, state)
		 VALUES ($1, $2, $3, 'log', 'text/plain', 10, 'abc', 'finalized')`,
		artifactID, other.Run.ID, f.principal.ProjectID)
	if err != nil {
		t.Fatalf("insert artifact: %v", err)
	}

	_, err = f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{
			Outcome: "success",
			Artifacts: []domain.ArtifactRef{{
				ArtifactID: artifactID, RunID: other.Run.ID,
				Name: "log", MediaType: "text/plain", Size: 10, SHA256: "abc",
			}},
		},
	})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}

func TestRetryableFailureKeepsTheTaskAvailable(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, run := f.claimTask(t)

	result, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "temporary", Message: "flaky", Retryable: true},
	})
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}
	if result.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", result.Status)
	}
	if result.Task.FailedAttempts != 1 {
		t.Fatalf("failed attempts = %d", result.Task.FailedAttempts)
	}

	refreshed, err := f.tasks.Get(ctx, f.principal, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if !refreshed.AvailableAt.After(time.Now()) {
		t.Fatalf("available at = %v", refreshed.AvailableAt)
	}
}

func TestPermanentFailureFailsTheTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	result, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "permanent", Message: "broken", Retryable: false},
	})
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}
	if result.Status != domain.TaskStatusFailed {
		t.Fatalf("status = %q, want failed", result.Status)
	}
}

func TestFailureBudgetFailsTheTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "work", MaxAttempts: 1,
	})
	_ = task
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	claimed, err := f.claims.Claim(ctx, f.principal, claimRequest(task.ID))
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}

	result, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Error: domain.RunError{Code: "temporary", Message: "flaky", Retryable: true},
	})
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}
	if result.Status != domain.TaskStatusFailed {
		t.Fatalf("status = %q, want failed", result.Status)
	}
}

func TestBlockDoesNotConsumeTheFailureBudget(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	result, err := f.runs.Block(ctx, f.principal, runs.BlockRequest{
		RunID: run.ID, FencingToken: run.FencingToken, Reason: "need input",
	})
	if err != nil {
		t.Fatalf("Block: %v", err)
	}
	if result.Status != domain.TaskStatusBlocked {
		t.Fatalf("status = %q, want blocked", result.Status)
	}
	if result.Task.FailedAttempts != 0 {
		t.Fatalf("failed attempts = %d", result.Task.FailedAttempts)
	}
}

func TestReleaseReturnsTheTaskToTheQueue(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

	result, err := f.runs.Release(ctx, f.principal, runs.ReleaseRequest{
		RunID: run.ID, FencingToken: run.FencingToken, Reason: "no time",
	})
	if err != nil {
		t.Fatalf("Release: %v", err)
	}
	if result.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", result.Status)
	}
	if result.Task.FailedAttempts != 0 {
		t.Fatalf("failed attempts = %d", result.Task.FailedAttempts)
	}
	if result.Run.Status != domain.RunStatusReleased {
		t.Fatalf("run status = %q", result.Run.Status)
	}
}

func TestCompletionUnblocksTheDependents(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	dependent, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}

	claimed := f.claimTaskFor(t, dependency.ID)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Result: domain.RunResult{Outcome: "success"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	refreshed, err := f.tasks.Get(ctx, f.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", refreshed.Status)
	}
}

func TestPermanentFailureBlocksTheDependents(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	dependent, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}

	claimed := f.claimTaskFor(t, dependency.ID)
	if _, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
		Error: domain.RunError{Code: "permanent", Message: "broken"},
	}); err != nil {
		t.Fatalf("Fail: %v", err)
	}

	refreshed, err := f.tasks.Get(ctx, f.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusBlocked {
		t.Fatalf("status = %q, want blocked", refreshed.Status)
	}
}

// A repeated completion returns the stored result: the answer of the first
// completion may have been lost on the way (SPEC IDEM-004).
func TestCompleteIsIdempotentWithoutARequestKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)
	result := domain.RunResult{Outcome: "success", Summary: "the work is done"}
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken, Result: result,
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	replayed, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken, Result: result,
	})
	if err != nil {
		t.Fatalf("the repeated completion failed: %v", err)
	}
	if replayed.Run.Result == nil || replayed.Run.Result.Summary != result.Summary {
		t.Fatalf("the stored result is not returned: %+v", replayed.Run.Result)
	}
	if replayed.Run.Status != domain.RunStatusSucceeded {
		t.Fatalf("run status = %q", replayed.Run.Status)
	}
}

// A repeated completion with another result is rejected: the stored result
// of the run stays untouched.
func TestCompleteWithAnotherResultIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)
	if _, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success", Summary: "the work is done"},
	}); err != nil {
		t.Fatalf("Complete: %v", err)
	}

	_, err := f.runs.Complete(ctx, f.principal, runs.CompleteRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Result: domain.RunResult{Outcome: "success", Summary: "another summary"},
	})
	if err == nil {
		t.Fatal("the completion with another result must be rejected")
	}
}
