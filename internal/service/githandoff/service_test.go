//go:build integration

package githandoff_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	service *githandoff.Service
	harness *testkit.Harness
	project domain.ProjectID
	agent   domain.AgentID
	profile domain.GitProfile
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()

	projectID := domain.NewProjectID()
	agentID := domain.NewAgentID()
	_, err := h.Pool.Exec(ctx,
		`INSERT INTO projects (id, name) VALUES ($1, $2)`, projectID, projectID.String())
	if err != nil {
		t.Fatalf("insert project: %v", err)
	}
	_, err = h.Pool.Exec(ctx,
		`INSERT INTO agents (id, project_id, name, token_hash) VALUES ($1, $2, 'a', $3)`,
		agentID, projectID, agentID.String())
	if err != nil {
		t.Fatalf("insert agent: %v", err)
	}

	profileID := domain.NewGitProfileID()
	_, err = h.Pool.Exec(ctx,
		`INSERT INTO project_git_profiles (id, project_id, name, source_remote,
		    result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, 'default', 'git@example.com:src.git',
		    'git@example.com:res.git', 'main', 'refs/heads/taskmesh/', ARRAY['example.com'])`,
		profileID, projectID)
	if err != nil {
		t.Fatalf("insert profile: %v", err)
	}

	return &fixture{
		service: githandoff.NewService(h.Pool),
		harness: h,
		project: projectID,
		agent:   agentID,
		profile: domain.GitProfile{
			ID:              profileID,
			ProjectID:       projectID,
			Name:            "default",
			SourceRemote:    "git@example.com:src.git",
			ResultRemote:    "git@example.com:res.git",
			TargetBranch:    "main",
			ResultRefPrefix: domain.DefaultResultRefPrefix,
			AllowedHosts:    []string{"example.com"},
		},
	}
}

// createTask stores a task.
func (f *fixture) createTask(t *testing.T, withProfile bool) domain.Task {
	t.Helper()
	ctx := context.Background()

	task := domain.Task{
		ID:               domain.NewTaskID(),
		ProjectID:        f.project,
		Title:            "task",
		Status:           domain.TaskStatusReady,
		ExecutionPolicy:  domain.ExecutionPolicyAny,
		ReviewPolicy:     domain.ReviewPolicyNone,
		WorkspaceMode:    domain.WorkspaceModeNone,
		AssignmentPolicy: domain.AssignmentPolicyAny,
		CreatedBy:        f.agent,
	}
	if withProfile {
		profileID := f.profile.ID
		task.GitProfileID = &profileID
	}

	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO tasks (id, project_id, title, status, execution_policy, review_policy,
		    workspace_mode, assignment_policy, created_by, git_profile_id)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		task.ID, task.ProjectID, task.Title, string(task.Status),
		string(task.ExecutionPolicy), string(task.ReviewPolicy),
		string(task.WorkspaceMode), string(task.AssignmentPolicy),
		task.CreatedBy, task.GitProfileID)
	if err != nil {
		t.Fatalf("insert task: %v", err)
	}
	return task
}

// createRun stores a run of a task.
func (f *fixture) createRun(t *testing.T, task domain.Task, attempt int) domain.Run {
	t.Helper()
	ctx := context.Background()

	run := domain.Run{
		ID:           domain.NewRunID(),
		TaskID:       task.ID,
		TaskRevision: 1,
		TaskSnapshot: domain.TaskSnapshot{Revision: 1, Title: task.Title},
		AgentID:      f.agent,
		Attempt:      attempt,
		FencingToken: 1,
		Status:       domain.RunStatusActive,
	}
	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO task_runs (id, task_id, task_revision, task_snapshot, agent_id,
		    attempt, fencing_token, status, lease_expires_at, started_at)
		 VALUES ($1, $2, $3, $4::jsonb, $5, $6, $7, 'active',
		    now() + interval '1 hour', now())`,
		run.ID, run.TaskID, run.TaskRevision, `{"revision":1,"title":"task"}`,
		run.AgentID, run.Attempt, int64(run.FencingToken))
	if err != nil {
		t.Fatalf("insert run: %v", err)
	}
	return run
}

// closeRun terminates a run so that a new run can be created.
func (f *fixture) closeRun(t *testing.T, runID domain.RunID) {
	t.Helper()
	_, err := f.harness.Pool.Exec(context.Background(),
		`UPDATE task_runs SET status = 'succeeded', finished_at = now() WHERE id = $1`, runID)
	if err != nil {
		t.Fatalf("close run: %v", err)
	}
}

// addDependency links two tasks.
func (f *fixture) addDependency(t *testing.T, task, dependency domain.TaskID) {
	t.Helper()
	_, err := f.harness.Pool.Exec(context.Background(),
		`INSERT INTO task_dependencies (task_id, depends_on_id) VALUES ($1, $2)`,
		task, dependency)
	if err != nil {
		t.Fatalf("insert dependency: %v", err)
	}
}

// saveResult stores a Git result manifest of a run.
func (f *fixture) saveResult(t *testing.T, run domain.Run, head string) {
	t.Helper()
	ctx := context.Background()
	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO run_git_results (run_id, git_profile_id, delivery, base_commit,
		    head_commit, result_ref, target_branch, verification)
		 VALUES ($1, $2, 'remote', '', $3, $4, 'main', 'self_reported')`,
		run.ID, f.profile.ID, head, "refs/heads/taskmesh/x/"+string(run.ID))
	if err != nil {
		t.Fatalf("insert result: %v", err)
	}
}

const shaA = "0123456789abcdef0123456789abcdef01234567"
const shaB = "abcdef0123456789abcdef0123456789abcdef01"

func TestPrepareRunHandoffIssuesUniqueResultRef(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}
	if prepared.Handoff == nil {
		t.Fatal("the handoff must be prepared")
	}
	ref := prepared.Handoff.ResultRef
	if ref != domain.DefaultResultRefPrefix+string(task.ID)+"/"+string(run.ID) {
		t.Fatalf("result ref = %q", ref)
	}
	if prepared.Handoff.TargetBranch != "main" {
		t.Fatalf("target branch = %q", prepared.Handoff.TargetBranch)
	}
	if prepared.Handoff.GitProfileID != f.profile.ID {
		t.Fatalf("profile = %s", prepared.Handoff.GitProfileID)
	}
}

// TestPrepareRunHandoffRejectsARemoteOutsideTheAllowlist checks that a run
// is not started with a profile whose remote points outside the host
// allowlist of the profile: the allowlist is the boundary of the project
// (SPEC §26 GIT-003).
func TestPrepareRunHandoffRejectsARemoteOutsideTheAllowlist(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	// The remote of the profile points to a host that is not in the
	// allowlist of the profile.
	f.profile.ResultRemote = "https://evil.example.com/res.git"
	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE project_git_profiles SET result_remote = $2 WHERE id = $1`,
		f.profile.ID, f.profile.ResultRemote); err != nil {
		t.Fatalf("update the profile: %v", err)
	}

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err == nil {
		t.Fatal("the handoff of a remote outside the allowlist must be refused")
	}
	if !strings.Contains(err.Error(), "allowlist") {
		t.Fatalf("the error must name the allowlist: %v", err)
	}
}

func TestPrepareRunHandoffWithoutProfileIsEmpty(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, false)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}
	if prepared.Handoff != nil {
		t.Fatal("a task without a Git profile has no handoff")
	}
}

func TestSingleGitInputProvidesTheBaseCommit(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency := f.createTask(t, true)
	dependencyRun := f.createRun(t, dependency, 1)
	f.saveResult(t, dependencyRun, shaA)
	_, err := f.harness.Pool.Exec(ctx,
		`UPDATE tasks SET status = 'done' WHERE id = $1`, dependency.ID)
	if err != nil {
		t.Fatalf("update task: %v", err)
	}

	task := f.createTask(t, true)
	f.addDependency(t, task.ID, dependency.ID)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}
	if prepared.Handoff.BaseCommit != shaA {
		t.Fatalf("base commit = %q, want %q", prepared.Handoff.BaseCommit, shaA)
	}
	if len(prepared.Inputs) != 1 || prepared.Inputs[0].HeadCommit != shaA {
		t.Fatalf("inputs = %v", prepared.Inputs)
	}
}

func TestMultipleGitInputsRequireIntegrationManifest(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first := f.createTask(t, true)
	firstRun := f.createRun(t, first, 1)
	f.saveResult(t, firstRun, shaA)

	second := f.createTask(t, true)
	secondRun := f.createRun(t, second, 1)
	f.saveResult(t, secondRun, shaB)

	for _, id := range []domain.TaskID{first.ID, second.ID} {
		_, err := f.harness.Pool.Exec(ctx,
			`UPDATE tasks SET status = 'done' WHERE id = $1`, id)
		if err != nil {
			t.Fatalf("update task: %v", err)
		}
	}

	task := f.createTask(t, true)
	f.addDependency(t, task.ID, first.ID)
	f.addDependency(t, task.ID, second.ID)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if domain.CodeOf(err) != domain.CodeIntegrationCommitReq {
		t.Fatalf("code = %q, want integration_commit_required", domain.CodeOf(err))
	}
}

func TestIntegrationManifestProvidesTheBaseCommit(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first := f.createTask(t, true)
	firstRun := f.createRun(t, first, 1)
	f.saveResult(t, firstRun, shaA)

	second := f.createTask(t, true)
	secondRun := f.createRun(t, second, 1)
	f.saveResult(t, secondRun, shaB)

	for _, id := range []domain.TaskID{first.ID, second.ID} {
		_, err := f.harness.Pool.Exec(ctx,
			`UPDATE tasks SET status = 'done' WHERE id = $1`, id)
		if err != nil {
			t.Fatalf("update task: %v", err)
		}
	}

	task := f.createTask(t, true)
	task.IntegrationManifest = &domain.IntegrationManifest{
		InputResults: []domain.GitInputResult{
			{RunID: firstRun.ID, HeadCommit: shaA},
			{RunID: secondRun.ID, HeadCommit: shaB},
		},
		TargetBaseCommit:  shaA,
		IntegrationCommit: shaB,
		Verification:      domain.VerificationSelfReported,
	}
	_, err := f.harness.Pool.Exec(ctx,
		`UPDATE tasks SET integration_manifest = $2::jsonb WHERE id = $1`,
		task.ID, `{"input_results":[{"run_id":"`+string(firstRun.ID)+
			`","head_commit":"`+shaA+`"},{"run_id":"`+string(secondRun.ID)+
			`","head_commit":"`+shaB+`"}],"target_base_commit":"`+shaA+
			`","integration_commit":"`+shaB+`","checks":[],"verification":"self_reported"}`)
	if err != nil {
		t.Fatalf("update manifest: %v", err)
	}
	f.addDependency(t, task.ID, first.ID)
	f.addDependency(t, task.ID, second.ID)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}
	if prepared.Handoff.BaseCommit != shaB {
		t.Fatalf("base commit = %q, want %q", prepared.Handoff.BaseCommit, shaB)
	}
}

func TestManifestWithWrongInputsIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first := f.createTask(t, true)
	firstRun := f.createRun(t, first, 1)
	f.saveResult(t, firstRun, shaA)

	second := f.createTask(t, true)
	secondRun := f.createRun(t, second, 1)
	f.saveResult(t, secondRun, shaB)

	for _, id := range []domain.TaskID{first.ID, second.ID} {
		_, err := f.harness.Pool.Exec(ctx,
			`UPDATE tasks SET status = 'done' WHERE id = $1`, id)
		if err != nil {
			t.Fatalf("update task: %v", err)
		}
	}

	task := f.createTask(t, true)
	_, err := f.harness.Pool.Exec(ctx,
		`UPDATE tasks SET integration_manifest = $2::jsonb WHERE id = $1`,
		task.ID, `{"input_results":[{"run_id":"`+string(firstRun.ID)+
			`","head_commit":"`+shaA+`"}],"target_base_commit":"`+shaA+
			`","integration_commit":"`+shaB+`","checks":[],"verification":"self_reported"}`)
	if err != nil {
		t.Fatalf("update manifest: %v", err)
	}
	f.addDependency(t, task.ID, first.ID)
	f.addDependency(t, task.ID, second.ID)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if domain.CodeOf(err) != domain.CodeIntegrationCommitReq {
		t.Fatalf("code = %q, want integration_commit_required", domain.CodeOf(err))
	}
}

func TestValidateGitResultAcceptsAConsistentResult(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}

	run.GitHandoff = prepared.Handoff
	result := &domain.GitResult{
		Kind:         "git",
		Delivery:     domain.GitDeliveryRemote,
		GitProfileID: f.profile.ID,
		BaseCommit:   prepared.Handoff.BaseCommit,
		HeadCommit:   shaA,
		ResultRef:    prepared.Handoff.ResultRef,
		TargetBranch: prepared.Handoff.TargetBranch,
		Verification: domain.VerificationSelfReported,
	}
	if err := f.service.ValidateGitResult(ctx, tx, run, result); err != nil {
		t.Fatalf("ValidateGitResult: %v", err)
	}
}

func TestValidateGitResultRejectsForeignResultRef(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}

	run.GitHandoff = prepared.Handoff
	result := &domain.GitResult{
		Delivery:     domain.GitDeliveryRemote,
		GitProfileID: f.profile.ID,
		BaseCommit:   prepared.Handoff.BaseCommit,
		HeadCommit:   shaA,
		ResultRef:    "refs/heads/taskmesh/other/run",
		TargetBranch: prepared.Handoff.TargetBranch,
		Verification: domain.VerificationSelfReported,
	}
	err = f.service.ValidateGitResult(ctx, tx, run, result)
	if domain.CodeOf(err) != domain.CodeGitRefConflict {
		t.Fatalf("code = %q, want git_ref_conflict", domain.CodeOf(err))
	}
}

func TestValidateGitResultRejectsForeignProfile(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}

	run.GitHandoff = prepared.Handoff
	result := &domain.GitResult{
		Delivery:     domain.GitDeliveryRemote,
		GitProfileID: domain.NewGitProfileID(),
		BaseCommit:   prepared.Handoff.BaseCommit,
		HeadCommit:   shaA,
		ResultRef:    prepared.Handoff.ResultRef,
		TargetBranch: prepared.Handoff.TargetBranch,
		Verification: domain.VerificationSelfReported,
	}
	err = f.service.ValidateGitResult(ctx, tx, run, result)
	if domain.CodeOf(err) != domain.CodeGitRemoteForbidden {
		t.Fatalf("code = %q, want git_remote_forbidden", domain.CodeOf(err))
	}
}

// baseCommit is the full commit SHA of the base of a run.
const baseCommit = "0123456789abcdef0123456789abcdef01234567"

// TestValidateGitResultRejectsAHeadThatDoesNotChangeTheBase checks that a
// result without changes is not a result: the worker has to publish the
// commit of its work (SPEC §26 GIT-003).
func TestValidateGitResultRejectsAHeadThatDoesNotChangeTheBase(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)
	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	run.GitHandoff = &domain.GitHandoff{
		GitProfileID: f.profile.ID,
		BaseCommit:   baseCommit,
		ResultRef:    domain.DefaultResultRefPrefix + string(task.ID) + "/" + string(run.ID),
		TargetBranch: "main",
		Delivery:     domain.GitDeliveryRemote,
	}

	err = f.service.ValidateGitResult(ctx, tx, run, &domain.GitResult{
		Kind:         "git",
		Delivery:     domain.GitDeliveryRemote,
		GitProfileID: f.profile.ID,
		BaseCommit:   baseCommit,
		HeadCommit:   baseCommit,
		ResultRef:    run.GitHandoff.ResultRef,
		TargetBranch: "main",
		Verification: domain.VerificationRunnerAttested,
	})
	if err == nil {
		t.Fatal("a result that does not change the base commit must be refused")
	}
	if !strings.Contains(err.Error(), "does not change the base commit") {
		t.Fatalf("the error must name the base commit: %v", err)
	}
}

func TestValidateGitResultRejectsShortSHA(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}

	run.GitHandoff = prepared.Handoff
	result := &domain.GitResult{
		Delivery:     domain.GitDeliveryRemote,
		GitProfileID: f.profile.ID,
		BaseCommit:   prepared.Handoff.BaseCommit,
		HeadCommit:   "abc123",
		ResultRef:    prepared.Handoff.ResultRef,
		TargetBranch: prepared.Handoff.TargetBranch,
		Verification: domain.VerificationSelfReported,
	}
	err = f.service.ValidateGitResult(ctx, tx, run, result)
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
}

func TestValidateGitResultRequiresBundleArtifact(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}

	run.GitHandoff = prepared.Handoff
	result := &domain.GitResult{
		Delivery:     domain.GitDeliveryBundle,
		GitProfileID: f.profile.ID,
		BaseCommit:   prepared.Handoff.BaseCommit,
		HeadCommit:   shaA,
		ResultRef:    prepared.Handoff.ResultRef,
		TargetBranch: prepared.Handoff.TargetBranch,
		Verification: domain.VerificationSelfReported,
	}
	err = f.service.ValidateGitResult(ctx, tx, run, result)
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
}

func TestValidateGitResultRejectsBundleOfAnotherRun(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)
	f.closeRun(t, run.ID)
	otherRun := f.createRun(t, task, 2)

	artifactID := domain.NewArtifactID()
	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO artifacts (id, run_id, project_id, name, media_type, size, sha256, state)
		 VALUES ($1, $2, $3, 'bundle', 'application/x-git-bundle', 10, 'abc', 'finalized')`,
		artifactID, otherRun.ID, f.project)
	if err != nil {
		t.Fatalf("insert artifact: %v", err)
	}

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	prepared, err := f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if err != nil {
		t.Fatalf("PrepareRunHandoff: %v", err)
	}

	run.GitHandoff = prepared.Handoff
	result := &domain.GitResult{
		Delivery:         domain.GitDeliveryBundle,
		GitProfileID:     f.profile.ID,
		BaseCommit:       prepared.Handoff.BaseCommit,
		HeadCommit:       shaA,
		ResultRef:        prepared.Handoff.ResultRef,
		TargetBranch:     prepared.Handoff.TargetBranch,
		BundleArtifactID: &artifactID,
		Verification:     domain.VerificationSelfReported,
	}
	err = f.service.ValidateGitResult(ctx, tx, run, result)
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}

func TestBuildContinuationPrefersTheReviewedAgent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	review := domain.Review{
		ID:         domain.NewReviewID(),
		TaskID:     task.ID,
		RunID:      run.ID,
		ReviewerID: f.agent,
		Decision:   domain.ReviewDecisionChangesRequested,
		HeadCommit: shaA,
	}
	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO task_reviews (id, task_id, run_id, task_revision, head_commit,
		    reviewer_id, decision, summary)
		 VALUES ($1, $2, $3, 1, $4, $5, 'changes_requested', 'fix it')`,
		review.ID, review.TaskID, review.RunID, review.HeadCommit, review.ReviewerID)
	if err != nil {
		t.Fatalf("insert review: %v", err)
	}

	continuation, err := f.service.BuildContinuation(ctx, review, run, nil)
	if err != nil {
		t.Fatalf("BuildContinuation: %v", err)
	}
	if continuation.ContinuationOf != run.ID {
		t.Fatalf("continuation of = %s, want %s", continuation.ContinuationOf, run.ID)
	}
	if continuation.PreferredAgentID != run.AgentID {
		t.Fatalf("preferred agent = %s, want %s", continuation.PreferredAgentID, run.AgentID)
	}
	if continuation.AssignmentPolicy != domain.AssignmentPolicyPreferOriginal {
		t.Fatalf("policy = %q", continuation.AssignmentPolicy)
	}
	if continuation.BaseCommit != shaA {
		t.Fatalf("base commit = %q", continuation.BaseCommit)
	}
	if continuation.PreferredUntil == nil {
		t.Fatal("the preference must have a deadline")
	}
	if continuation.Summary != "fix it" {
		t.Fatalf("summary = %q, want the stored review summary", continuation.Summary)
	}
	if continuation.TaskRevision != 1 {
		t.Fatalf("task revision = %d, want the stored review revision 1", continuation.TaskRevision)
	}
	if continuation.HeadCommit != shaA {
		t.Fatalf("head commit = %q, want %q", continuation.HeadCommit, shaA)
	}
}

func TestBuildContinuationRejectsApproval(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)

	review := domain.Review{
		ID:         domain.NewReviewID(),
		TaskID:     task.ID,
		RunID:      run.ID,
		ReviewerID: f.agent,
		Decision:   domain.ReviewDecisionApproved,
	}
	_, err := f.service.BuildContinuation(ctx, review, run, nil)
	if domain.CodeOf(err) != domain.CodeInvalidState {
		t.Fatalf("code = %q, want invalid_state", domain.CodeOf(err))
	}
}

func TestProfileOfAnotherProjectIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	otherProject := domain.NewProjectID()
	otherAgent := domain.NewAgentID()
	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO projects (id, name) VALUES ($1, $2)`, otherProject, otherProject.String())
	if err != nil {
		t.Fatalf("insert project: %v", err)
	}
	_, err = f.harness.Pool.Exec(ctx,
		`INSERT INTO agents (id, project_id, name, token_hash) VALUES ($1, $2, 'b', $3)`,
		otherAgent, otherProject, otherAgent.String())
	if err != nil {
		t.Fatalf("insert agent: %v", err)
	}

	task := f.createTask(t, true)
	task.ProjectID = otherProject
	run := f.createRun(t, task, 1)

	tx, err := f.harness.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	_, err = f.service.PrepareRunHandoff(ctx, tx, githandoff.PrepareRequest{
		Task: task, RunID: run.ID, Attempt: 1,
	})
	if domain.CodeOf(err) != domain.CodeGitRemoteForbidden {
		t.Fatalf("code = %q, want git_remote_forbidden", domain.CodeOf(err))
	}
}

// addReview stores a changes-requested review with one finding of a run.
func (f *fixture) addReview(t *testing.T, task domain.Task, run domain.Run) domain.Review {
	t.Helper()
	ctx := context.Background()

	review := domain.Review{
		ID:         domain.NewReviewID(),
		TaskID:     task.ID,
		RunID:      run.ID,
		ReviewerID: f.agent,
		Decision:   domain.ReviewDecisionChangesRequested,
		Summary:    "needs rework",
	}
	_, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO task_reviews (id, task_id, run_id, task_revision, reviewer_id, decision, summary)
		 VALUES ($1, $2, $3, 1, $4, 'changes_requested', $5)`,
		review.ID, review.TaskID, review.RunID, review.ReviewerID, review.Summary)
	if err != nil {
		t.Fatalf("insert review: %v", err)
	}

	findingID := domain.NewReviewFindingID()
	_, err = f.harness.Pool.Exec(ctx,
		`INSERT INTO review_findings (review_id, finding_id, severity, path, line, body, required)
		 VALUES ($1, $2, 'major', 'main.go', 7, 'fix the bug', true)`,
		review.ID, findingID)
	if err != nil {
		t.Fatalf("insert finding: %v", err)
	}
	return review
}

// TestHandoffForRunWithoutGitReturnsReviewFindings checks that a run
// without a Git handoff returns a successful envelope with the findings
// of the linked review instead of git_result_required (FIND-007).
func TestHandoffForRunWithoutGitReturnsReviewFindings(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, false)
	run := f.createRun(t, task, 1)
	review := f.addReview(t, task, run)

	handoff, err := f.service.HandoffForRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("HandoffForRun: %v", err)
	}
	if handoff.GitAvailable {
		t.Fatal("a run without a Git handoff must report git_available=false")
	}
	if handoff.Task.ID != task.ID || handoff.Run.ID != run.ID {
		t.Fatalf("the envelope must carry the task and the run: %+v", handoff)
	}
	if handoff.Profile != nil || handoff.Handoff != nil {
		t.Fatalf("profile and handoff must be null without Git: %+v %+v", handoff.Profile, handoff.Handoff)
	}
	if handoff.HeadCommit != nil || handoff.Delivery != nil || handoff.ResultRef != nil ||
		handoff.BaseCommit != nil || handoff.TargetBranch != nil {
		t.Fatalf("the Git scalars must be null without Git: %+v", handoff)
	}
	if handoff.Verification != nil {
		t.Fatalf("verification must be null without Git, got %q", *handoff.Verification)
	}
	if handoff.Review == nil || handoff.Review.ID != review.ID {
		t.Fatalf("review = %+v", handoff.Review)
	}
	if len(handoff.Findings) != 1 || handoff.Findings[0].Body != "fix the bug" {
		t.Fatalf("findings = %+v", handoff.Findings)
	}
	if handoff.ReviewID == nil || *handoff.ReviewID != review.ID {
		t.Fatalf("review_id = %v", handoff.ReviewID)
	}
	if handoff.Summary == nil || *handoff.Summary != review.Summary {
		t.Fatalf("summary = %v", handoff.Summary)
	}

	encoded, err := json.Marshal(handoff)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if !strings.Contains(string(encoded), `"findings":[{`) {
		t.Fatalf("the top-level findings key must be lower case: %s", encoded)
	}
	for _, key := range []string{
		`"head_commit":null`, `"delivery":null`, `"result_ref":null`,
		`"base_commit":null`, `"target_branch":null`, `"verification":null`,
	} {
		if !strings.Contains(string(encoded), key) {
			t.Fatalf("the JSON must contain %s: %s", key, encoded)
		}
	}
	if strings.Contains(string(encoded), `"Findings":`) {
		t.Fatalf("the JSON must not contain the capitalized Findings key: %s", encoded)
	}
}

// TestHandoffForRunWithoutGitAndWithoutReview checks the empty envelope:
// findings=[], review_id=null, summary=null (FIND-007).
func TestHandoffForRunWithoutGitAndWithoutReview(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, false)
	run := f.createRun(t, task, 1)

	handoff, err := f.service.HandoffForRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("HandoffForRun: %v", err)
	}
	if handoff.GitAvailable || handoff.Profile != nil || handoff.Handoff != nil {
		t.Fatalf("the Git envelope must be empty: %+v", handoff)
	}
	if handoff.Review != nil || handoff.ReviewID != nil || handoff.Summary != nil {
		t.Fatalf("review fields must be null without a review: %+v", handoff)
	}
	if handoff.HeadCommit != nil || handoff.Delivery != nil || handoff.ResultRef != nil ||
		handoff.BaseCommit != nil || handoff.TargetBranch != nil || handoff.Verification != nil {
		t.Fatalf("the Git scalars must be null without Git: %+v", handoff)
	}
	if handoff.Findings == nil || len(handoff.Findings) != 0 {
		t.Fatalf("findings must be an empty array, got %+v", handoff.Findings)
	}

	encoded, err := json.Marshal(handoff)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, key := range []string{
		`"git_available":false`, `"profile":null`, `"handoff":null`,
		`"head_commit":null`, `"delivery":null`, `"result_ref":null`,
		`"base_commit":null`, `"target_branch":null`, `"verification":null`,
		`"findings":[]`, `"review":null`, `"review_id":null`, `"summary":null`,
	} {
		if !strings.Contains(string(encoded), key) {
			t.Fatalf("the JSON must contain %s: %s", key, encoded)
		}
	}
}

// TestHandoffForRunWithGitKeepsTheContract checks that a Git run keeps
// its previous read model, now with git_available=true and the top-level
// review fields (FIND-006).
func TestHandoffForRunWithGitKeepsTheContract(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task := f.createTask(t, true)
	run := f.createRun(t, task, 1)
	review := f.addReview(t, task, run)
	f.saveResult(t, run, shaA)

	_, err := f.harness.Pool.Exec(ctx,
		`UPDATE task_runs SET git_profile_id = $2, source_remote = $3, result_remote = $4,
		    target_branch = 'main', result_ref = $5, base_commit = $6, delivery = 'remote'
		 WHERE id = $1`,
		run.ID, f.profile.ID, f.profile.SourceRemote, f.profile.ResultRemote,
		"refs/heads/taskmesh/x/"+string(run.ID), shaB)
	if err != nil {
		t.Fatalf("attach the Git handoff: %v", err)
	}

	handoff, err := f.service.HandoffForRun(ctx, run.ID)
	if err != nil {
		t.Fatalf("HandoffForRun: %v", err)
	}
	if !handoff.GitAvailable {
		t.Fatal("a Git run must report git_available=true")
	}
	if handoff.Profile == nil || handoff.Profile.ID != f.profile.ID {
		t.Fatalf("profile = %+v", handoff.Profile)
	}
	if handoff.Handoff == nil || handoff.Handoff.BaseCommit != shaB {
		t.Fatalf("handoff = %+v", handoff.Handoff)
	}
	if handoff.HeadCommit == nil || *handoff.HeadCommit != shaA ||
		handoff.BaseCommit == nil || *handoff.BaseCommit != shaB ||
		handoff.TargetBranch == nil || *handoff.TargetBranch != "main" ||
		handoff.Delivery == nil || *handoff.Delivery != "remote" ||
		handoff.Verification == nil || *handoff.Verification != string(domain.VerificationSelfReported) {
		t.Fatalf("Git scalars = head %v base %v branch %v delivery %v verification %v",
			handoff.HeadCommit, handoff.BaseCommit, handoff.TargetBranch, handoff.Delivery, handoff.Verification)
	}
	if handoff.ResultRef == nil || *handoff.ResultRef != "refs/heads/taskmesh/x/"+string(run.ID) {
		t.Fatalf("result ref = %v", handoff.ResultRef)
	}
	if handoff.Review == nil || handoff.Review.ID != review.ID || len(handoff.Findings) != 1 {
		t.Fatalf("review = %+v findings = %+v", handoff.Review, handoff.Findings)
	}
	if handoff.ReviewID == nil || *handoff.ReviewID != review.ID {
		t.Fatalf("review_id = %v", handoff.ReviewID)
	}
	if handoff.Summary == nil || *handoff.Summary != review.Summary {
		t.Fatalf("summary = %v", handoff.Summary)
	}

	encoded, err := json.Marshal(handoff)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	for _, key := range []string{
		`"git_available":true`,
		`"head_commit":"` + shaA + `"`,
		`"delivery":"remote"`,
		`"verification":"self_reported"`,
		`"base_commit":"` + shaB + `"`,
		`"target_branch":"main"`,
		`"findings":[{`,
	} {
		if !strings.Contains(string(encoded), key) {
			t.Fatalf("the JSON must contain %s: %s", key, encoded)
		}
	}
	for _, key := range []string{`"Findings":`, `"BaseCommit":`, `"TargetBranch":`} {
		if strings.Contains(string(encoded), key) {
			t.Fatalf("the JSON must not contain the capitalized key %s: %s", key, encoded)
		}
	}
}
