//go:build integration

package runs_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
)

// salvagedWork is the Git block of a failed attempt of a run.
func salvagedWork(run domain.Run) *domain.RunSalvaged {
	bundle := domain.ArtifactID(domain.NewArtifactID())
	return &domain.RunSalvaged{
		BaseCommit:       run.GitHandoff.BaseCommit,
		HeadCommit:       strings.Repeat("b", 40),
		ResultRef:        run.GitHandoff.ResultRef,
		Delivery:         domain.GitDeliveryBundle,
		BundleArtifactID: &bundle,
	}
}

// claimGitTask creates a task with a Git profile and claims it.
func (f *fixture) claimGitTask(t *testing.T) (domain.Task, domain.Run) {
	t.Helper()
	return f.claimGitTaskWithPolicy(t, domain.ReviewPolicyNone)
}

// claimGitTaskWithPolicy creates a task with a Git profile and the given
// review policy and claims it.
func (f *fixture) claimGitTaskWithPolicy(t *testing.T,
	policy domain.ReviewPolicy) (domain.Task, domain.Run) {
	t.Helper()
	ctx := context.Background()

	profileID := domain.NewGitProfileID()
	if _, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO project_git_profiles (id, project_id, name, source_remote,
		    result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, $3, 'git@example.com:src.git',
		    'git@example.com:res.git', 'main', 'refs/heads/taskmesh/', ARRAY['example.com'])`,
		profileID, f.principal.ProjectID, profileID.String()); err != nil {
		t.Fatalf("insert profile: %v", err)
	}

	task, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{
		Title:        "git work",
		GitProfileID: &profileID,
		BaseCommit:   strings.Repeat("a", 40),
		ReviewPolicy: policy,
	})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	result, err := f.claims.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if result.Run.GitHandoff == nil || result.Run.GitHandoff.ResultRef == "" {
		t.Fatalf("the run has no Git handoff: %+v", result.Run)
	}
	return *result.Task, *result.Run
}

// storedSalvaged returns the salvaged block stored for a run.
func (f *fixture) storedSalvaged(t *testing.T, runID domain.RunID) *domain.RunSalvaged {
	t.Helper()
	var raw []byte
	if err := f.harness.Pool.QueryRow(context.Background(),
		`SELECT salvaged FROM task_runs WHERE id = $1`, runID).Scan(&raw); err != nil {
		t.Fatalf("read salvaged: %v", err)
	}
	if len(raw) == 0 || string(raw) == "null" {
		return nil
	}
	var salvaged domain.RunSalvaged
	if err := json.Unmarshal(raw, &salvaged); err != nil {
		t.Fatalf("decode salvaged: %v", err)
	}
	return &salvaged
}

// TestFailStoresTheSalvagedWork checks that the Git work of a failed attempt
// is stored apart from the result and the error.
func TestFailStoresTheSalvagedWork(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, run := f.claimGitTask(t)
	expected := salvagedWork(run)

	result, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error:      domain.RunError{Code: "temporary", Message: "flaky", Retryable: true},
		Salvaged:   expected,
		RequestKey: "fail-salvaged-1",
	})
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}

	// The salvage is not an accepted result: the task and the budget behave
	// exactly like a plain retryable failure.
	if result.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", result.Status)
	}
	if result.Task.FailedAttempts != 1 {
		t.Fatalf("failed attempts = %d", result.Task.FailedAttempts)
	}
	if result.Run.Status != domain.RunStatusFailed {
		t.Fatalf("run status = %q", result.Run.Status)
	}
	if result.Run.Result != nil {
		t.Fatalf("the salvage is stored as the result: %+v", result.Run.Result)
	}
	if result.Run.Salvaged == nil {
		t.Fatal("the run carries no salvaged block")
	}
	if result.Run.Salvaged.HeadCommit != expected.HeadCommit {
		t.Fatalf("head = %q", result.Run.Salvaged.HeadCommit)
	}

	stored := f.storedSalvaged(t, run.ID)
	if stored == nil {
		t.Fatal("the salvaged block is not stored")
	}
	if stored.ResultRef != expected.ResultRef || stored.Delivery != expected.Delivery {
		t.Fatalf("stored salvage = %+v", stored)
	}
	if stored.BundleArtifactID == nil || *stored.BundleArtifactID != *expected.BundleArtifactID {
		t.Fatalf("bundle artifact = %v", stored.BundleArtifactID)
	}

	refreshed, err := f.tasks.Get(ctx, f.principal, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusReady {
		t.Fatalf("task status = %q, want ready", refreshed.Status)
	}
}

// TestFailWithSalvagedWorkIsIdempotent checks that a repeated failure with
// the same request key does not consume the budget or write a second
// mutation.
func TestFailWithSalvagedWorkIsIdempotent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, run := f.claimGitTask(t)
	events := f.countEvents(t, task.ID)
	request := runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error:      domain.RunError{Code: "temporary", Message: "flaky", Retryable: true},
		Salvaged:   salvagedWork(run),
		RequestKey: "fail-salvaged-replay",
	}

	first, err := f.runs.Fail(ctx, f.principal, request)
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}
	second, err := f.runs.Fail(ctx, f.principal, request)
	if err != nil {
		t.Fatalf("repeated Fail: %v", err)
	}

	if second.Status != first.Status || second.Task.FailedAttempts != 1 {
		t.Fatalf("the replay changed the task: %+v", second.Task)
	}
	if got := f.countEvents(t, task.ID); got != events+1 {
		t.Fatalf("events = %d, want %d", got, events+1)
	}

	var runsCount int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID).Scan(&runsCount); err != nil {
		t.Fatalf("count runs: %v", err)
	}
	if runsCount != 1 {
		t.Fatalf("runs = %d, want 1", runsCount)
	}
}

// TestFailWithoutSalvagedWorkKeepsTheOldBehavior checks that a client
// without the block reports a plain failure.
func TestFailWithoutSalvagedWorkKeepsTheOldBehavior(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	_, run := f.claimTask(t)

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
	if result.Run.Salvaged != nil {
		t.Fatalf("a plain failure has a salvage: %+v", result.Run.Salvaged)
	}
	if stored := f.storedSalvaged(t, run.ID); stored != nil {
		t.Fatalf("a plain failure stores a salvage: %+v", stored)
	}
}

// TestSalvagedWorkDoesNotEnterReview checks that a review-required task does
// not move to review: the salvage is not an accepted result.
func TestSalvagedWorkDoesNotEnterReview(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, run := f.claimGitTaskWithPolicy(t, domain.ReviewPolicyRequired)

	result, err := f.runs.Fail(ctx, f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error:    domain.RunError{Code: "temporary", Message: "failed", Retryable: true},
		Salvaged: salvagedWork(run),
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

	var reviews int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID).Scan(&reviews); err != nil {
		t.Fatalf("count reviews: %v", err)
	}
	if reviews != 0 {
		t.Fatalf("a salvage created a review: %d", reviews)
	}

	var salvagedFlag bool
	var data []byte
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT data FROM task_events WHERE task_id = $1 AND type = 'task.failed'`,
		task.ID).Scan(&data); err != nil {
		t.Fatalf("read the event: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(data, &payload); err != nil {
		t.Fatalf("decode the event: %v", err)
	}
	salvagedFlag, _ = payload["salvaged"].(bool)
	if !salvagedFlag {
		t.Fatalf("the failure event has no salvaged flag: %s", data)
	}
}
