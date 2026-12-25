//go:build integration

package acceptance

import (
	"context"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
)

const (
	headA = "0123456789abcdef0123456789abcdef01234567"
	headB = "abcdef0123456789abcdef0123456789abcdef01"
	headC = "fedcba9876543210fedcba9876543210fedcba98"
)

// prepareGitDependencies создаёт две Git-зависимости с принятым результатом.
func prepareGitDependencies(t *testing.T, s *scenario) (domain.Task, domain.Task, domain.Run, domain.Run) {
	t.Helper()
	ctx := context.Background()

	profileID := domain.NewGitProfileID()
	if _, err := s.harness.Pool.Exec(ctx,
		`INSERT INTO project_git_profiles (id, project_id, name, source_remote,
		    result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, 'default', 'git@example.com:src.git',
		    'git@example.com:res.git', 'main', 'refs/heads/taskmesh/', ARRAY['example.com'])`,
		profileID, s.principal.ProjectID); err != nil {
		t.Fatalf("insert profile: %v", err)
	}

	first := s.createTask(t, tasks.CreateRequest{Title: "first", GitProfileID: &profileID})
	firstClaim, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &first.ID})
	if err != nil {
		t.Fatalf("Claim first: %v", err)
	}
	if _, err := s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: firstClaim.Run.ID, FencingToken: firstClaim.Run.FencingToken,
		Result: domain.RunResult{
			Outcome: "success",
			Git: &domain.GitResult{
				Kind: "git", Delivery: domain.GitDeliveryRemote,
				GitProfileID: profileID,
				BaseCommit:   firstClaim.Handoff.BaseCommit,
				HeadCommit:   headA,
				ResultRef:    firstClaim.Handoff.ResultRef,
				TargetBranch: "main",
				Verification: domain.VerificationSelfReported,
			},
		},
	}); err != nil {
		t.Fatalf("Complete first: %v", err)
	}

	second := s.createTask(t, tasks.CreateRequest{Title: "second", GitProfileID: &profileID})
	secondClaim, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &second.ID})
	if err != nil {
		t.Fatalf("Claim second: %v", err)
	}
	if _, err := s.runs.Complete(ctx, s.principal, runs.CompleteRequest{
		RunID: secondClaim.Run.ID, FencingToken: secondClaim.Run.FencingToken,
		Result: domain.RunResult{
			Outcome: "success",
			Git: &domain.GitResult{
				Kind: "git", Delivery: domain.GitDeliveryRemote,
				GitProfileID: profileID,
				BaseCommit:   secondClaim.Handoff.BaseCommit,
				HeadCommit:   headB,
				ResultRef:    secondClaim.Handoff.ResultRef,
				TargetBranch: "main",
				Verification: domain.VerificationSelfReported,
			},
		},
	}); err != nil {
		t.Fatalf("Complete second: %v", err)
	}

	return first, second, *firstClaim.Run, *secondClaim.Run
}

// TestIntegrationManifestRegistration проверяет регистрацию манифеста через
// revisioned PATCH и её влияние на claim.
func TestIntegrationManifestRegistration(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	first, second, firstRun, secondRun := prepareGitDependencies(t, s)

	dependent := s.createTask(t, tasks.CreateRequest{
		Title: "integration", GitProfileID: first.GitProfileID,
	})
	if _, err := s.tasks.AddDependency(ctx, s.principal,
		dependent.ID, first.ID); err != nil {
		t.Fatalf("Add dependency: %v", err)
	}
	if _, err := s.tasks.AddDependency(ctx, s.principal,
		dependent.ID, second.ID); err != nil {
		t.Fatalf("Add dependency: %v", err)
	}

	// Without the manifest the claim is rejected.
	_, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &dependent.ID})
	if domain.CodeOf(err) != domain.CodeIntegrationCommitReq {
		t.Fatalf("code = %q, want integration_commit_required", domain.CodeOf(err))
	}

	// The integrator registers the manifest through a revisioned PATCH.
	current, err := s.tasks.Get(ctx, s.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	updated, err := s.tasks.Update(ctx, s.principal, tasks.UpdateRequest{
		TaskID: dependent.ID, ExpectedRevision: current.Revision,
		IntegrationManifest: &domain.IntegrationManifest{
			InputResults: []domain.GitInputResult{
				{RunID: firstRun.ID, HeadCommit: headA},
				{RunID: secondRun.ID, HeadCommit: headB},
			},
			TargetBaseCommit:  headA,
			IntegrationCommit: headC,
			Checks:            []string{"integration-test"},
			Verification:      domain.VerificationSelfReported,
		},
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if updated.IntegrationManifest == nil {
		t.Fatal("the manifest must be stored")
	}
	if updated.Revision != current.Revision+1 || updated.ContentRevision != current.ContentRevision+1 {
		t.Fatalf("revision/content = %d/%d, want %d/%d",
			updated.Revision, updated.ContentRevision,
			current.Revision+1, current.ContentRevision+1)
	}

	// The claim now uses the integration commit as the base.
	claimed, err := s.claims.Claim(ctx, s.principal, claim.Request{TaskID: &dependent.ID})
	if err != nil {
		t.Fatalf("Claim: %v", err)
	}
	if claimed.Handoff.BaseCommit != headC {
		t.Fatalf("base commit = %q, want %q", claimed.Handoff.BaseCommit, headC)
	}
}

// TestIntegrationManifestRejectsWrongInputs проверяет отклонение манифеста,
// который не совпадает с прямыми Git-зависимостями.
func TestIntegrationManifestRejectsWrongInputs(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	first, second, _, secondRun := prepareGitDependencies(t, s)

	dependent := s.createTask(t, tasks.CreateRequest{
		Title: "integration", GitProfileID: first.GitProfileID,
	})
	if _, err := s.tasks.AddDependency(ctx, s.principal,
		dependent.ID, first.ID); err != nil {
		t.Fatalf("Add dependency: %v", err)
	}
	if _, err := s.tasks.AddDependency(ctx, s.principal,
		dependent.ID, second.ID); err != nil {
		t.Fatalf("Add dependency: %v", err)
	}

	current, err := s.tasks.Get(ctx, s.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	// The manifest names only one of the two inputs.
	_, err = s.tasks.Update(ctx, s.principal, tasks.UpdateRequest{
		TaskID: dependent.ID, ExpectedRevision: current.Revision,
		IntegrationManifest: &domain.IntegrationManifest{
			InputResults: []domain.GitInputResult{
				{RunID: secondRun.ID, HeadCommit: headB},
			},
			TargetBaseCommit:  headA,
			IntegrationCommit: headC,
			Verification:      domain.VerificationSelfReported,
		},
	})
	if domain.CodeOf(err) != domain.CodeIntegrationCommitReq {
		t.Fatalf("code = %q, want integration_commit_required", domain.CodeOf(err))
	}
}

// TestIntegrationManifestRejectsShortSHA проверяет требование полных SHA.
func TestIntegrationManifestRejectsShortSHA(t *testing.T) {
	s := newScenario(t)
	ctx := context.Background()

	first, second, firstRun, secondRun := prepareGitDependencies(t, s)

	dependent := s.createTask(t, tasks.CreateRequest{
		Title: "integration", GitProfileID: first.GitProfileID,
	})
	if _, err := s.tasks.AddDependency(ctx, s.principal,
		dependent.ID, first.ID); err != nil {
		t.Fatalf("Add dependency: %v", err)
	}
	if _, err := s.tasks.AddDependency(ctx, s.principal,
		dependent.ID, second.ID); err != nil {
		t.Fatalf("Add dependency: %v", err)
	}

	current, err := s.tasks.Get(ctx, s.principal, dependent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}

	_, err = s.tasks.Update(ctx, s.principal, tasks.UpdateRequest{
		TaskID: dependent.ID, ExpectedRevision: current.Revision,
		IntegrationManifest: &domain.IntegrationManifest{
			InputResults: []domain.GitInputResult{
				{RunID: firstRun.ID, HeadCommit: headA},
				{RunID: secondRun.ID, HeadCommit: headB},
			},
			TargetBaseCommit:  headA,
			IntegrationCommit: "abc123",
			Verification:      domain.VerificationSelfReported,
		},
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
}
