//go:build integration

package commands_test

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
)

// gitSourceRepo creates a local Git repository with two commits and returns
// the directory plus the base and head SHAs.
func gitSourceRepo(t *testing.T) (string, string, string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	dir := t.TempDir()
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run("init", "--quiet")
	if err := os.WriteFile(filepath.Join(dir, "file.txt"), []byte("one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("add", "file.txt")
	run("commit", "--quiet", "-m", "first")
	base := run("rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(dir, "file.txt"), []byte("two\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("add", "file.txt")
	run("commit", "--quiet", "-m", "second")
	head := run("rev-parse", "HEAD")
	return dir, base, head
}

// createGitTask creates a Git task for the fixture project and claims it.
func (f *fixture) createGitTask(t *testing.T, sourceRemote, baseCommit string,
	policy domain.ReviewPolicy) (domain.Task, domain.Run) {

	t.Helper()
	ctx := context.Background()
	profileID := domain.NewGitProfileID()
	if _, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO project_git_profiles (id, project_id, name, source_remote,
		    result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, $3, $4, $4, 'main', 'refs/heads/taskmesh/', '{}')`,
		profileID, f.principal.ProjectID, profileID.String(), sourceRemote); err != nil {
		t.Fatalf("insert profile: %v", err)
	}
	task, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{
		Title:        "git work",
		GitProfileID: &profileID,
		BaseCommit:   baseCommit,
		ReviewPolicy: policy,
	})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	result, err := f.claims.Claim(ctx, f.principal, claim.Request{TaskID: &task.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	return *result.Task, *result.Run
}

// failWithSalvage fails a claimed Git run and stores the salvaged head.
func (f *fixture) failWithSalvage(t *testing.T, run domain.Run, head string) domain.Task {
	t.Helper()
	result, err := f.runs.Fail(context.Background(), f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "temporary", Message: "flaky", Retryable: true},
		Salvaged: &domain.RunSalvaged{
			BaseCommit: run.GitHandoff.BaseCommit,
			HeadCommit: head,
			ResultRef:  run.GitHandoff.ResultRef,
			Delivery:   domain.GitDeliveryRemote,
		},
	})
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}
	return result.Task
}

// failPlain fails a claimed Git run without a salvaged head.
func (f *fixture) failPlain(t *testing.T, run domain.Run) domain.Task {
	t.Helper()
	result, err := f.runs.Fail(context.Background(), f.principal, runs.FailRequest{
		RunID: run.ID, FencingToken: run.FencingToken,
		Error: domain.RunError{Code: "temporary", Message: "flaky", Retryable: true},
	})
	if err != nil {
		t.Fatalf("Fail: %v", err)
	}
	return result.Task
}

// setSalvaged writes a salvaged block directly for validation tests.
func (f *fixture) setSalvaged(t *testing.T, runID domain.RunID, salvaged domain.RunSalvaged) {
	t.Helper()
	raw, err := json.Marshal(salvaged)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.harness.Pool.Exec(context.Background(),
		`UPDATE task_runs SET salvaged = $2 WHERE id = $1`, runID, raw); err != nil {
		t.Fatalf("set salvaged: %v", err)
	}
}

// countTaskEvents counts the events of a task of one type.
func (f *fixture) countTaskEvents(t *testing.T, taskID domain.TaskID, eventType string) int {
	t.Helper()
	var count int
	if err := f.harness.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM task_events WHERE task_id = $1 AND type = $2`,
		taskID, eventType).Scan(&count); err != nil {
		t.Fatalf("count events: %v", err)
	}
	return count
}

func TestAdvanceBaseMovesTheBaseToTheSalvagedHead(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	repo, base, head := gitSourceRepo(t)

	task, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
	failed := f.failWithSalvage(t, run, head)
	if failed.BaseCommit != base {
		t.Fatalf("base after failure = %q, want %q", failed.BaseCommit, base)
	}

	result, err := f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
		TaskID:           task.ID,
		RunID:            run.ID,
		ExpectedRevision: failed.Revision,
		RequestKey:       "advance-1",
	})
	if err != nil {
		t.Fatalf("AdvanceBase: %v", err)
	}
	if result.OldBaseCommit != base || result.NewBaseCommit != head {
		t.Fatalf("old/new base = %q/%q, want %q/%q", result.OldBaseCommit, result.NewBaseCommit, base, head)
	}
	if result.DryRun {
		t.Fatal("a real run must not be reported as a dry run")
	}
	if result.Task.BaseCommit != head {
		t.Fatalf("base commit = %q, want %q", result.Task.BaseCommit, head)
	}
	if result.Task.Revision != failed.Revision+1 {
		t.Fatalf("revision = %d, want %d", result.Task.Revision, failed.Revision+1)
	}
	if result.Task.Status != failed.Status {
		t.Fatalf("status = %q, want %q", result.Task.Status, failed.Status)
	}
	if result.Task.FailedAttempts != failed.FailedAttempts {
		t.Fatalf("failed attempts = %d, want %d", result.Task.FailedAttempts, failed.FailedAttempts)
	}

	var storedBase string
	var storedRevision int64
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT base_commit, revision FROM tasks WHERE id = $1`, task.ID).
		Scan(&storedBase, &storedRevision); err != nil {
		t.Fatalf("read task: %v", err)
	}
	if storedBase != head || storedRevision != failed.Revision+1 {
		t.Fatalf("stored base/revision = %q/%d", storedBase, storedRevision)
	}

	var runID, oldBase, newBase, operator, agentID, eventRunID string
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT data->>'run_id', data->>'old_base_commit', data->>'new_base_commit',
		        data->>'operator', agent_id::text, run_id::text
		 FROM task_events WHERE task_id = $1 AND type = $2`,
		task.ID, eventstore.TypeTaskBaseAdvanced).
		Scan(&runID, &oldBase, &newBase, &operator, &agentID, &eventRunID); err != nil {
		t.Fatalf("read audit event: %v", err)
	}
	if runID != string(run.ID) || eventRunID != string(run.ID) {
		t.Fatalf("event run = %q/%q, want %q", runID, eventRunID, run.ID)
	}
	if oldBase != base || newBase != head {
		t.Fatalf("event bases = %q/%q, want %q/%q", oldBase, newBase, base, head)
	}
	if operator != string(f.principal.AgentID) || agentID != string(f.principal.AgentID) {
		t.Fatalf("event operator = %q/%q, want %q", operator, agentID, f.principal.AgentID)
	}
}

func TestAdvanceBaseIsIdempotentByRequestKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	repo, base, head := gitSourceRepo(t)

	task, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
	failed := f.failWithSalvage(t, run, head)
	request := commands.AdvanceBaseRequest{
		TaskID:           task.ID,
		RunID:            run.ID,
		ExpectedRevision: failed.Revision,
		RequestKey:       "advance-replay",
	}

	first, err := f.commands.AdvanceBase(ctx, f.principal, request)
	if err != nil {
		t.Fatalf("AdvanceBase: %v", err)
	}
	second, err := f.commands.AdvanceBase(ctx, f.principal, request)
	if err != nil {
		t.Fatalf("AdvanceBase replay: %v", err)
	}
	if second.Task.Revision != first.Task.Revision || second.Task.BaseCommit != first.Task.BaseCommit {
		t.Fatalf("replay changed the task: %+v", second.Task)
	}
	if got := f.countTaskEvents(t, task.ID, eventstore.TypeTaskBaseAdvanced); got != 1 {
		t.Fatalf("base_advanced events = %d, want 1", got)
	}

	// Reusing the key with another payload is an idempotency conflict.
	changed := request
	changed.ExpectedRevision = failed.Revision + 5
	if _, err := f.commands.AdvanceBase(ctx, f.principal, changed); domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
	}

	// A new key cannot advance the base to the same head again.
	repeated := request
	repeated.RequestKey = "advance-again"
	repeated.ExpectedRevision = first.Task.Revision
	if _, err := f.commands.AdvanceBase(ctx, f.principal, repeated); domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
}

func TestAdvanceBaseDryRunDoesNotChangeTheTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	repo, base, head := gitSourceRepo(t)

	task, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
	failed := f.failWithSalvage(t, run, head)
	beforeEvents := f.countTaskEvents(t, task.ID, eventstore.TypeTaskBaseAdvanced)

	request := commands.AdvanceBaseRequest{
		TaskID:           task.ID,
		RunID:            run.ID,
		ExpectedRevision: failed.Revision,
		RequestKey:       "advance-dry",
		DryRun:           true,
	}
	planned, err := f.commands.AdvanceBase(ctx, f.principal, request)
	if err != nil {
		t.Fatalf("AdvanceBase dry run: %v", err)
	}
	if !planned.DryRun || planned.OldBaseCommit != base || planned.NewBaseCommit != head {
		t.Fatalf("dry run result = %+v", planned)
	}
	if planned.Task.BaseCommit != base || planned.Task.Revision != failed.Revision {
		t.Fatalf("dry run changed the task: %+v", planned.Task)
	}
	if got := f.countTaskEvents(t, task.ID, eventstore.TypeTaskBaseAdvanced); got != beforeEvents {
		t.Fatalf("dry run wrote an event: %d != %d", got, beforeEvents)
	}
	var idempotency int
	if err := f.harness.Pool.QueryRow(ctx,
		`SELECT count(*) FROM idempotency_records WHERE operation = 'task.advance_base'`).
		Scan(&idempotency); err != nil {
		t.Fatal(err)
	}
	if idempotency != 0 {
		t.Fatalf("dry run reserved %d request keys", idempotency)
	}

	// The same request key works for the real command after the dry run.
	request.DryRun = false
	applied, err := f.commands.AdvanceBase(ctx, f.principal, request)
	if err != nil {
		t.Fatalf("AdvanceBase after dry run: %v", err)
	}
	if applied.Task.BaseCommit != head {
		t.Fatalf("base = %q, want %q", applied.Task.BaseCommit, head)
	}
}

func TestAdvanceBaseChecksTheSourceRemote(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	_, base, head := gitSourceRepo(t)
	missingRemote := filepath.Join(t.TempDir(), "missing.git")

	task, run := f.createGitTask(t, missingRemote, base, domain.ReviewPolicyNone)
	failed := f.failWithSalvage(t, run, head)
	request := commands.AdvanceBaseRequest{
		TaskID:           task.ID,
		RunID:            run.ID,
		ExpectedRevision: failed.Revision,
		RequestKey:       "advance-fetch",
	}

	_, err := f.commands.AdvanceBase(ctx, f.principal, request)
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request: %v", domain.CodeOf(err), err)
	}
	refreshed, err := f.tasks.Get(ctx, f.principal, task.ID)
	if err != nil {
		t.Fatal(err)
	}
	if refreshed.BaseCommit != base || refreshed.Revision != failed.Revision {
		t.Fatalf("a failed fetch changed the task: %+v", refreshed)
	}
	if got := f.countTaskEvents(t, task.ID, eventstore.TypeTaskBaseAdvanced); got != 0 {
		t.Fatalf("a failed fetch wrote %d events", got)
	}

	request.SkipFetchCheck = true
	applied, err := f.commands.AdvanceBase(ctx, f.principal, request)
	if err != nil {
		t.Fatalf("AdvanceBase with --skip-fetch-check: %v", err)
	}
	if applied.Task.BaseCommit != head {
		t.Fatalf("base = %q, want %q", applied.Task.BaseCommit, head)
	}
}

func TestAdvanceBaseValidation(t *testing.T) {
	t.Run("no salvaged head", func(t *testing.T) {
		f := newFixture(t)
		ctx := context.Background()
		repo, base, _ := gitSourceRepo(t)
		task, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
		failed := f.failPlain(t, run)
		_, err := f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
			TaskID: task.ID, RunID: run.ID,
			ExpectedRevision: failed.Revision, RequestKey: "no-salvage",
			SkipFetchCheck: true,
		})
		if domain.CodeOf(err) != domain.CodeInvalidRequest ||
			!strings.Contains(err.Error(), "no salvaged head") {
			t.Fatalf("err = %v, want a clear no salvaged head error", err)
		}
	})

	t.Run("short head", func(t *testing.T) {
		f := newFixture(t)
		ctx := context.Background()
		repo, base, _ := gitSourceRepo(t)
		task, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
		failed := f.failPlain(t, run)
		f.setSalvaged(t, run.ID, domain.RunSalvaged{
			BaseCommit: base, HeadCommit: "abc",
			ResultRef: run.GitHandoff.ResultRef, Delivery: domain.GitDeliveryRemote,
		})
		_, err := f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
			TaskID: task.ID, RunID: run.ID,
			ExpectedRevision: failed.Revision, RequestKey: "short-head",
			SkipFetchCheck: true,
		})
		if domain.CodeOf(err) != domain.CodeInvalidRequest {
			t.Fatalf("code = %q, want invalid_request: %v", domain.CodeOf(err), err)
		}
	})

	t.Run("head equals current base", func(t *testing.T) {
		f := newFixture(t)
		ctx := context.Background()
		repo, base, _ := gitSourceRepo(t)
		task, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
		failed := f.failPlain(t, run)
		f.setSalvaged(t, run.ID, domain.RunSalvaged{
			BaseCommit: base, HeadCommit: base,
			ResultRef: run.GitHandoff.ResultRef, Delivery: domain.GitDeliveryRemote,
		})
		_, err := f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
			TaskID: task.ID, RunID: run.ID,
			ExpectedRevision: failed.Revision, RequestKey: "same-base",
			SkipFetchCheck: true,
		})
		if domain.CodeOf(err) != domain.CodeInvalidRequest {
			t.Fatalf("code = %q, want invalid_request: %v", domain.CodeOf(err), err)
		}
	})

	t.Run("foreign run", func(t *testing.T) {
		f := newFixture(t)
		ctx := context.Background()
		repo, base, head := gitSourceRepo(t)
		_, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
		f.failWithSalvage(t, run, head)
		other, err := f.tasks.Create(ctx, f.principal, tasks.CreateRequest{Title: "other"})
		if err != nil {
			t.Fatal(err)
		}
		_, err = f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
			TaskID: other.ID, RunID: run.ID,
			ExpectedRevision: other.Revision, RequestKey: "foreign-run",
			SkipFetchCheck: true,
		})
		if domain.CodeOf(err) != domain.CodeInvalidRequest {
			t.Fatalf("code = %q, want invalid_request: %v", domain.CodeOf(err), err)
		}
	})

	t.Run("running task", func(t *testing.T) {
		f := newFixture(t)
		ctx := context.Background()
		repo, base, _ := gitSourceRepo(t)
		task, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
		_, err := f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
			TaskID: task.ID, RunID: run.ID,
			ExpectedRevision: task.Revision, RequestKey: "running-task",
			SkipFetchCheck: true,
		})
		if domain.CodeOf(err) != domain.CodeInvalidState {
			t.Fatalf("code = %q, want invalid_state: %v", domain.CodeOf(err), err)
		}
	})

	t.Run("review task", func(t *testing.T) {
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
		current, err := f.tasks.Get(ctx, f.principal, task.ID)
		if err != nil {
			t.Fatal(err)
		}
		if current.Status != domain.TaskStatusReview {
			t.Fatalf("status = %q, want review", current.Status)
		}
		_, err = f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
			TaskID: task.ID, RunID: run.ID,
			ExpectedRevision: current.Revision, RequestKey: "review-task",
			SkipFetchCheck: true,
		})
		if domain.CodeOf(err) != domain.CodeInvalidState {
			t.Fatalf("code = %q, want invalid_state: %v", domain.CodeOf(err), err)
		}
	})

	t.Run("expected revision required", func(t *testing.T) {
		f := newFixture(t)
		ctx := context.Background()
		task := f.createTask(t, tasks.CreateRequest{Title: "work"})
		_, err := f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
			TaskID: task.ID, RunID: domain.NewRunID(), RequestKey: "no-revision",
		})
		if domain.CodeOf(err) != domain.CodeInvalidRequest {
			t.Fatalf("code = %q, want invalid_request: %v", domain.CodeOf(err), err)
		}
	})

	t.Run("stale revision", func(t *testing.T) {
		f := newFixture(t)
		ctx := context.Background()
		repo, base, head := gitSourceRepo(t)
		task, run := f.createGitTask(t, repo, base, domain.ReviewPolicyNone)
		failed := f.failWithSalvage(t, run, head)
		_, err := f.commands.AdvanceBase(ctx, f.principal, commands.AdvanceBaseRequest{
			TaskID: task.ID, RunID: run.ID,
			ExpectedRevision: failed.Revision + 1, RequestKey: "stale-revision",
			SkipFetchCheck: true,
		})
		if domain.CodeOf(err) != domain.CodeRevisionConflict {
			t.Fatalf("code = %q, want revision_conflict: %v", domain.CodeOf(err), err)
		}
	})

	t.Run("administration scope required", func(t *testing.T) {
		f := newFixture(t)
		ctx := context.Background()
		task := f.createTask(t, tasks.CreateRequest{Title: "work"})
		limited := &auth.Principal{
			AgentID:   f.principal.AgentID,
			ProjectID: f.principal.ProjectID,
			Scopes:    []domain.Scope{domain.ScopeTasksRead},
		}
		_, err := f.commands.AdvanceBase(ctx, limited, commands.AdvanceBaseRequest{
			TaskID: task.ID, RunID: domain.NewRunID(),
			ExpectedRevision: task.Revision, RequestKey: "limited-scope",
		})
		if domain.CodeOf(err) != domain.CodeForbidden {
			t.Fatalf("code = %q, want forbidden: %v", domain.CodeOf(err), err)
		}
	})
}
