package githandoff

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/gitstore"
)

// Continuation describes the continuation of a reviewed run.
//
// The continuation does not allocate a run id, a fencing token or a result
// ref: the next run is created by an ordinary claim (SPEC §26 REWORK-002).
type Continuation struct {
	// ContinuationOf is the reviewed run.
	ContinuationOf domain.RunID
	// ReviewID is the review that requested the rework.
	ReviewID domain.ReviewID
	// BaseCommit is the head commit of the reviewed result.
	BaseCommit string `json:"base_commit"`
	// AssignmentPolicy is the policy that applies to the next claim.
	AssignmentPolicy domain.AssignmentPolicy
	// PreferredAgentID is the agent that performed the reviewed run.
	PreferredAgentID domain.AgentID
	// PreferredUntil is the deadline of the assignment preference.
	PreferredUntil *time.Time
	// Findings are the open findings of the review.
	Findings []domain.ReviewFinding `json:"findings"`
}

// DefaultPreferredWindow is the duration of the assignment preference after
// a changes requested review.
const DefaultPreferredWindow = 30 * time.Minute

// BuildContinuation builds the continuation of a reviewed run.
//
// Every changes requested sets the preferred agent to the agent of the
// reviewed run and links the continuation to the very same run, so a rework
// performed by another agent prefers that agent in the next cycle
// (SPEC §26 REWORK-003).
func (s *Service) BuildContinuation(ctx context.Context, review domain.Review,
	reviewedRun domain.Run, preferredUntil *time.Time) (Continuation, error) {

	if review.Decision != domain.ReviewDecisionChangesRequested {
		return Continuation{}, domain.NewError(domain.CodeInvalidState,
			"the review decision %q does not request a rework", review.Decision)
	}
	if review.RunID != reviewedRun.ID {
		return Continuation{}, domain.NewError(domain.CodeInvalidState,
			"the review does not belong to the run")
	}

	base := review.HeadCommit
	if base == "" && reviewedRun.Result != nil && reviewedRun.Result.Git != nil {
		base = reviewedRun.Result.Git.HeadCommit
	}
	if base != "" && !IsFullSHA(base) {
		return Continuation{}, domain.NewError(domain.CodeInvalidRequest,
			"the reviewed head commit must be a full commit SHA")
	}

	policy := domain.AssignmentPolicyPreferOriginal
	deadline := preferredUntil
	if deadline == nil {
		computed := time.Now().UTC().Add(DefaultPreferredWindow)
		deadline = &computed
	}

	findings, err := s.reviewFindings(ctx, review.ID)
	if err != nil {
		return Continuation{}, err
	}

	return Continuation{
		ContinuationOf:   reviewedRun.ID,
		ReviewID:         review.ID,
		BaseCommit:       base,
		AssignmentPolicy: policy,
		PreferredAgentID: reviewedRun.AgentID,
		PreferredUntil:   deadline,
		Findings:         findings,
	}, nil
}

// reviewFindings returns the findings of a review.
func (s *Service) reviewFindings(ctx context.Context, reviewID domain.ReviewID) (
	[]domain.ReviewFinding, error) {

	stored, err := s.reviews.ByID(ctx, reviewID)
	if err != nil {
		return nil, err
	}
	return stored.Findings, nil
}

// ReviewerHandoff is the public read model of a reviewable result.
//
// The reviewer receives everything it needs to fetch and verify the result
// without access to the worker machine and without the worker credentials
// (SPEC §26 GIT-004).
type ReviewerHandoff struct {
	// Task is the task the result belongs to.
	Task domain.Task `json:"task"`
	// Run is the reviewed run.
	Run domain.Run `json:"run"`
	// Profile is the Git remote profile of the project.
	Profile domain.GitProfile `json:"profile"`
	// Handoff is the immutable Git snapshot of the run.
	Handoff domain.GitHandoff `json:"handoff"`
	// HeadCommit is the reported head commit.
	HeadCommit string `json:"head_commit"`
	// Delivery is the delivery of the result.
	Delivery string `json:"delivery"`
	// ResultRef is the server issued result ref.
	ResultRef string `json:"result_ref"`
	// BaseCommit is the base commit of the run.
	BaseCommit string
	// TargetBranch is the target branch of the profile.
	TargetBranch string `json:"target_branch"`
	// Inputs are the Git results the run was built on.
	Inputs []domain.GitInputResult `json:"inputs"`
	// Integration is the integration manifest of a multi-input task.
	Integration *domain.IntegrationManifest `json:"integration,omitempty"`
	// Checks are the self reported checks of the result.
	Checks []string `json:"checks"`
	// Verification is the verification level of the result.
	Verification domain.VerificationLevel `json:"verification"`
	// Review is the review record of the run, if any.
	Review *domain.Review `json:"review,omitempty"`
	// Findings are the findings of the review.
	Findings []domain.ReviewFinding
	// ContinuationOf is the reviewed run of a rework.
	ContinuationOf *domain.RunID `json:"continuation_of,omitempty"`
}

// HandoffForRun builds the reviewer read model of a run.
func (s *Service) HandoffForRun(ctx context.Context, runID domain.RunID) (ReviewerHandoff, error) {
	run, err := s.runs.Get(ctx, runID)
	if err != nil {
		return ReviewerHandoff{}, err
	}
	task, err := s.tasks.Get(ctx, run.TaskID)
	if err != nil {
		return ReviewerHandoff{}, err
	}
	if run.GitHandoff == nil {
		return ReviewerHandoff{}, domain.NewError(domain.CodeGitResultRequired,
			"the run has no Git handoff")
	}

	profile, err := s.profile(ctx, nil, task.ProjectID, run.GitHandoff.GitProfileID)
	if err != nil {
		return ReviewerHandoff{}, err
	}

	handoff := ReviewerHandoff{
		Task:           task,
		Run:            run,
		Profile:        profile,
		Handoff:        *run.GitHandoff,
		HeadCommit:     run.GitHandoff.BaseCommit,
		Delivery:       run.GitHandoff.Delivery,
		ResultRef:      run.GitHandoff.ResultRef,
		BaseCommit:     run.GitHandoff.BaseCommit,
		TargetBranch:   run.GitHandoff.TargetBranch,
		Verification:   domain.VerificationSelfReported,
		ContinuationOf: run.ContinuationOf,
	}

	manifest, err := s.resultOf(ctx, run.ID)
	if err != nil {
		return ReviewerHandoff{}, err
	}
	if manifest != nil {
		handoff.HeadCommit = manifest.HeadCommit
		handoff.Delivery = manifest.Delivery
		handoff.Inputs = manifest.InputResults
		handoff.Integration = manifest.Integration
		handoff.Checks = manifest.Checks
		handoff.Verification = manifest.Verification
	}

	review, err := s.reviewOf(ctx, run.ID)
	if err != nil {
		return ReviewerHandoff{}, err
	}
	if review != nil {
		handoff.Review = review
		handoff.Findings = review.Findings
	}

	return handoff, nil
}

// resultOf returns the Git result manifest of a run, if any.
func (s *Service) resultOf(ctx context.Context, runID domain.RunID) (*gitstore.Manifest, error) {
	manifest, err := s.git.ByRun(ctx, runID)
	if errors.Is(err, domain.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return &manifest, nil
}

// reviewOf returns the review record of a run, if any.
func (s *Service) reviewOf(ctx context.Context, runID domain.RunID) (*domain.Review, error) {
	review, err := s.reviews.ByRun(ctx, runID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return nil, nil
		}
		return nil, fmt.Errorf("githandoff: read review: %w", err)
	}
	return &review, nil
}
