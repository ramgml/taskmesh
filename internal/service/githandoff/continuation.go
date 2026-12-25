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
	// Summary is the summary of the review that requested the rework.
	Summary string `json:"summary"`
	// TaskRevision is the content revision checked by the reviewer
	// (Review.TaskRevision).
	TaskRevision int64 `json:"task_revision"`
	// ContentRevision is the explicit alias of TaskRevision.
	ContentRevision int64 `json:"content_revision"`
	// HeadCommit is the head commit recorded on the requesting review,
	// empty for a non-Git result. Unlike BaseCommit it has no fallback
	// to the reviewed run result.
	HeadCommit string `json:"head_commit"`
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

	stored, err := s.reviews.ByID(ctx, review.ID)
	if err != nil {
		return Continuation{}, err
	}
	findings := stored.Findings
	if findings == nil {
		findings = []domain.ReviewFinding{}
	}

	// The review passed by the caller is authoritative; the stored
	// record only fills the fields a partially built review leaves
	// empty (the same reason the findings are re-read above).
	summary := review.Summary
	if summary == "" {
		summary = stored.Summary
	}
	taskRevision := review.TaskRevision
	if taskRevision == 0 {
		taskRevision = stored.TaskRevision
	}
	headCommit := review.HeadCommit
	if headCommit == "" {
		headCommit = stored.HeadCommit
	}

	return Continuation{
		ContinuationOf:   reviewedRun.ID,
		ReviewID:         review.ID,
		BaseCommit:       base,
		AssignmentPolicy: policy,
		PreferredAgentID: reviewedRun.AgentID,
		PreferredUntil:   deadline,
		Findings:         findings,
		Summary:          summary,
		TaskRevision:     taskRevision,
		ContentRevision:  taskRevision,
		HeadCommit:       headCommit,
	}, nil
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
	// ContentRevision is the content token of the reviewed result: the
	// linked review's content revision when a review exists, otherwise
	// the run's content token (Run.TaskRevision). Additive alias; the
	// task JSON already carries its own current content_revision.
	ContentRevision int64 `json:"content_revision"`
	// GitAvailable reports whether the run has a Git handoff. Without one
	// the Git fields stay empty or null and the review fields still
	// describe the linked review (FIND-007).
	GitAvailable bool `json:"git_available"`
	// Profile is the Git remote profile of the project, or nil without a
	// Git handoff.
	Profile *domain.GitProfile `json:"profile"`
	// Handoff is the immutable Git snapshot of the run, or nil without a
	// Git handoff.
	Handoff *domain.GitHandoff `json:"handoff"`
	// HeadCommit is the reported head commit, or nil without a Git
	// result.
	HeadCommit *string `json:"head_commit"`
	// Delivery is the delivery of the result, or nil without a Git
	// result.
	Delivery *string `json:"delivery"`
	// ResultRef is the server issued result ref, or nil without a Git
	// handoff.
	ResultRef *string `json:"result_ref"`
	// BaseCommit is the base commit of the run, or nil without a Git
	// handoff.
	BaseCommit *string `json:"base_commit"`
	// TargetBranch is the target branch of the profile, or nil without a
	// Git handoff.
	TargetBranch *string `json:"target_branch"`
	// Inputs are the Git results the run was built on.
	Inputs []domain.GitInputResult `json:"inputs"`
	// Integration is the integration manifest of a multi-input task.
	Integration *domain.IntegrationManifest `json:"integration,omitempty"`
	// Checks are the self reported checks of the result.
	Checks []string `json:"checks"`
	// Verification is the verification level of the result, or nil
	// without a Git result.
	Verification *string `json:"verification"`
	// Review is the review record of the run, if any.
	Review *domain.Review `json:"review"`
	// Findings are the findings of the review.
	Findings []domain.ReviewFinding `json:"findings"`
	// ReviewID is the id of the linked review, or nil when the run has
	// not been reviewed.
	ReviewID *domain.ReviewID `json:"review_id"`
	// Summary is the summary of the linked review, or nil when the run
	// has not been reviewed.
	Summary *string `json:"summary"`
	// ContinuationOf is the reviewed run of a rework.
	ContinuationOf *domain.RunID `json:"continuation_of,omitempty"`
}

// HandoffForRun builds the reviewer read model of a run.
//
// A run without a Git handoff still returns a successful envelope
// (FIND-007): the task and the run are loaded, the Git fields stay empty
// or null with git_available=false, and the review and its findings are
// returned through the linked review record.
func (s *Service) HandoffForRun(ctx context.Context, runID domain.RunID) (ReviewerHandoff, error) {
	run, err := s.runs.Get(ctx, runID)
	if err != nil {
		return ReviewerHandoff{}, err
	}
	task, err := s.tasks.Get(ctx, run.TaskID)
	if err != nil {
		return ReviewerHandoff{}, err
	}

	handoff := ReviewerHandoff{
		Task:            task,
		Run:             run,
		ContentRevision: run.TaskRevision,
		Findings:        []domain.ReviewFinding{},
		Inputs:          []domain.GitInputResult{},
		Checks:          []string{},
		ContinuationOf:  run.ContinuationOf,
	}

	if run.GitHandoff == nil {
		if err := s.applyReview(ctx, &handoff, run.ID); err != nil {
			return ReviewerHandoff{}, err
		}
		return handoff, nil
	}

	profile, err := s.profile(ctx, nil, task.ProjectID, run.GitHandoff.GitProfileID)
	if err != nil {
		return ReviewerHandoff{}, err
	}

	handoff.GitAvailable = true
	handoff.Profile = &profile
	handoff.Handoff = run.GitHandoff
	handoff.HeadCommit = stringPtr(run.GitHandoff.BaseCommit)
	handoff.Delivery = stringPtr(run.GitHandoff.Delivery)
	handoff.ResultRef = stringPtr(run.GitHandoff.ResultRef)
	handoff.BaseCommit = stringPtr(run.GitHandoff.BaseCommit)
	handoff.TargetBranch = stringPtr(run.GitHandoff.TargetBranch)
	handoff.Verification = stringPtr(string(domain.VerificationSelfReported))

	manifest, err := s.resultOf(ctx, run.ID)
	if err != nil {
		return ReviewerHandoff{}, err
	}
	if manifest != nil {
		handoff.HeadCommit = stringPtr(manifest.HeadCommit)
		handoff.Delivery = stringPtr(manifest.Delivery)
		if manifest.InputResults != nil {
			handoff.Inputs = manifest.InputResults
		}
		handoff.Integration = manifest.Integration
		if manifest.Checks != nil {
			handoff.Checks = manifest.Checks
		}
		handoff.Verification = stringPtr(string(manifest.Verification))
	}

	if err := s.applyReview(ctx, &handoff, run.ID); err != nil {
		return ReviewerHandoff{}, err
	}

	return handoff, nil
}

// stringPtr returns a pointer to a copy of value.
func stringPtr(value string) *string {
	return &value
}

// applyReview attaches the review of a run to the handoff, if any.
//
// Without a review the review stays null and the findings stay an empty
// array (FIND-007).
func (s *Service) applyReview(ctx context.Context, handoff *ReviewerHandoff,
	runID domain.RunID) error {

	review, err := s.reviewOf(ctx, runID)
	if err != nil {
		return err
	}
	if review == nil {
		return nil
	}
	handoff.Review = review
	if review.ContentRevision != 0 {
		handoff.ContentRevision = review.ContentRevision
	} else {
		handoff.ContentRevision = review.TaskRevision
	}
	if review.Findings != nil {
		handoff.Findings = review.Findings
	}
	reviewID := review.ID
	handoff.ReviewID = &reviewID
	summary := review.Summary
	handoff.Summary = &summary
	return nil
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
