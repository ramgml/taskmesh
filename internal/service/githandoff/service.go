// Package githandoff implements the Git handoff, the dependency input
// resolution and the continuation builder.
//
// The package is provider neutral: it validates GitHub and SourceCraft
// profiles with exactly the same code path and the server-side validation
// never performs a network call. The server cannot prove that a commit is
// fetchable or that its ancestry holds, so every result stays self reported
// until a reviewer or a CI system verifies it independently (SPEC §26).
// FetchCommit is the explicit operator-side check used by admin advance-base.
package githandoff

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres/artifactstore"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/gitstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/reviewstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/runstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
)

// Service is the Git handoff service.
type Service struct {
	pool      *pgxpool.Pool
	tasks     *taskstore.Repository
	runs      *runstore.Repository
	git       *gitstore.Repository
	artifacts *artifactstore.Repository
	reviews   *reviewstore.Repository
	auth      *pgauth.Store
}

// NewService creates a Git handoff service.
func NewService(pool *pgxpool.Pool) *Service {
	return &Service{
		pool:      pool,
		tasks:     taskstore.NewRepository(pool),
		runs:      runstore.NewRepository(pool),
		git:       gitstore.NewRepository(pool),
		artifacts: artifactstore.NewRepository(pool),
		reviews:   reviewstore.NewRepository(pool),
		auth:      pgauth.NewStore(pool),
	}
}

// shaPattern matches a full Git commit SHA.
var shaPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

// RemoteHost returns the host of a Git remote.
//
// The remote of a profile is written as an HTTP(S) URL, an SSH URL or the
// scp-like form of SSH. The host of a local remote is empty: a local path
// belongs to the node and not to a network.
func RemoteHost(remote string) string {
	value := strings.TrimSpace(remote)
	if value == "" {
		return ""
	}
	if strings.HasPrefix(value, "file://") {
		return ""
	}
	if index := strings.Index(value, "://"); index >= 0 {
		rest := value[index+3:]
		if at := strings.Index(rest, "@"); at >= 0 {
			rest = rest[at+1:]
		}
		if slash := strings.Index(rest, "/"); slash >= 0 {
			rest = rest[:slash]
		}
		return strings.ToLower(rest)
	}
	// The scp-like form of SSH: git@host:owner/repo.git
	if at := strings.Index(value, "@"); at >= 0 {
		rest := value[at+1:]
		if colon := strings.Index(rest, ":"); colon >= 0 {
			rest = rest[:colon]
		}
		return strings.ToLower(rest)
	}
	return ""
}

// HostAllowed reports whether the host of a remote is in the allowlist of
// the profile. A remote without a host (a local path) is always allowed.
func HostAllowed(profile domain.GitProfile, remote string) bool {
	host := RemoteHost(remote)
	if host == "" {
		return true
	}
	for _, allowed := range profile.AllowedHosts {
		if strings.EqualFold(strings.TrimSpace(allowed), host) {
			return true
		}
	}
	return false
}

// IsFullSHA reports whether the value is a full Git commit SHA.
func IsFullSHA(value string) bool {
	return shaPattern.MatchString(value)
}

// PrepareRequest describes the Git handoff of a new run.
type PrepareRequest struct {
	// Task is the task the run belongs to.
	Task domain.Task
	// RunID is the already allocated run.
	RunID domain.RunID
	// Attempt is the number of the attempt.
	Attempt int
	// ContinuationOf is the reviewed run of a rework.
	ContinuationOf *domain.RunID
	// ReviewID is the review that requested the rework.
	ReviewID *domain.ReviewID
}

// PrepareRunHandoff builds the immutable Git snapshot of a run.
//
// The function is called inside the claim transaction: the run id, the
// fencing token and the result ref are allocated there and nowhere else
// (SPEC §26 GIT-002). A task without a Git profile has no handoff and the
// function returns an empty snapshot.
func (s *Service) PrepareRunHandoff(ctx context.Context, tx pgx.Tx,
	req PrepareRequest) (Prepared, error) {

	if req.Task.GitProfileID == nil {
		return Prepared{}, nil
	}

	profile, err := s.profile(ctx, tx, req.Task.ProjectID, *req.Task.GitProfileID)
	if err != nil {
		return Prepared{}, err
	}

	base, inputs, integration, err := s.resolveInputs(ctx, tx, req.Task)
	if err != nil {
		return Prepared{}, err
	}

	// The worker may not publish outside the remotes of the profile: the
	// host allowlist of the profile is the boundary of the project
	// (SPEC §26 GIT-003).
	for _, remote := range []string{profile.SourceRemote, profile.ResultRemote} {
		if !HostAllowed(profile, remote) {
			return Prepared{}, domain.NewError(domain.CodeGitRemoteForbidden,
				"the remote of the profile is outside the host allowlist").
				WithDetail("remote", remote).
				WithDetail("allowed_hosts", strings.Join(profile.AllowedHosts, ","))
		}
	}

	ref, err := resultRef(profile, req.Task.ID, req.RunID)
	if err != nil {
		return Prepared{}, err
	}

	handoff := &domain.GitHandoff{
		GitProfileID: profile.ID,
		SourceRemote: profile.SourceRemote,
		ResultRemote: profile.ResultRemote,
		TargetBranch: profile.TargetBranch,
		ResultRef:    ref,
		BaseCommit:   base,
		Delivery:     domain.GitDeliveryRemote,
	}

	return Prepared{
		Handoff:     handoff,
		Inputs:      inputs,
		Integration: integration,
	}, nil
}

// Prepared is the outcome of the handoff preparation.
type Prepared struct {
	// Handoff is the immutable Git snapshot of the run.
	Handoff *domain.GitHandoff
	// Inputs are the Git results the run is built on.
	Inputs []domain.GitInputResult
	// Integration is the integration manifest of a multi-input task.
	Integration *domain.IntegrationManifest
}

// ResolveInputs returns the Git inputs and the integration manifest of a
// task.
//
// The inputs are the direct dependencies with an accepted Git result. A
// non-Git dependency influences the readiness only and never enters the
// manifest (SPEC §26 GIT-008).
func (s *Service) ResolveInputs(ctx context.Context, tx pgx.Tx,
	task domain.Task) ([]domain.GitInputResult, *domain.IntegrationManifest, error) {

	rows, err := tx.Query(ctx,
		`SELECT d.depends_on_id, r.run_id, r.head_commit
		 FROM task_dependencies d
		 JOIN tasks t ON t.id = d.depends_on_id
		 JOIN LATERAL (
		     SELECT gr.run_id, gr.head_commit
		     FROM run_git_results gr
		     JOIN task_runs tr ON tr.id = gr.run_id
		     WHERE tr.task_id = d.depends_on_id
		     ORDER BY tr.attempt DESC, tr.started_at DESC
		     LIMIT 1) r ON true
		 WHERE d.task_id = $1 AND t.status = 'done'
		 ORDER BY d.depends_on_id`, task.ID)
	if err != nil {
		return nil, nil, fmt.Errorf("githandoff: read dependency inputs: %w", err)
	}
	defer rows.Close()

	inputs := make([]domain.GitInputResult, 0)
	for rows.Next() {
		var (
			dependency domain.TaskID
			input      domain.GitInputResult
		)
		if err := rows.Scan(&dependency, &input.RunID, &input.HeadCommit); err != nil {
			return nil, nil, fmt.Errorf("githandoff: scan dependency input: %w", err)
		}
		inputs = append(inputs, input)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, fmt.Errorf("githandoff: iterate dependency inputs: %w", err)
	}

	return inputs, task.IntegrationManifest, nil
}

// resolveInputs computes the base commit and the inputs of a task.
//
//   - no Git input: the base commit of the task is used;
//   - one Git input: the head of the input is the base (SPEC §26 GIT-007);
//   - several Git inputs: an integration manifest is required
//     (SPEC §26 GIT-008).
func (s *Service) resolveInputs(ctx context.Context, tx pgx.Tx,
	task domain.Task) (string, []domain.GitInputResult, *domain.IntegrationManifest, error) {

	inputs, manifest, err := s.ResolveInputs(ctx, tx, task)
	if err != nil {
		return "", nil, nil, err
	}

	switch len(inputs) {
	case 0:
		return task.BaseCommit, inputs, manifest, nil
	case 1:
		if task.BaseCommit != "" {
			return task.BaseCommit, inputs, manifest, nil
		}
		return inputs[0].HeadCommit, inputs, manifest, nil
	default:
		if manifest == nil || len(manifest.InputResults) == 0 {
			return "", nil, nil, domain.NewError(domain.CodeIntegrationCommitReq,
				"task %s has %d Git inputs and requires an integration commit",
				task.ID, len(inputs)).
				WithDetail("task_id", string(task.ID)).
				WithDetail("input_count", len(inputs))
		}
		if err := validateManifest(task, inputs, manifest); err != nil {
			return "", nil, nil, err
		}
		return manifest.IntegrationCommit, inputs, manifest, nil
	}
}

// validateManifest checks that the manifest belongs to the current revision
// and names exactly the direct Git inputs.
//
// The server cannot prove the ancestry of the integration commit from a
// single SHA, so the manifest stays self reported (SPEC §26 GIT-008).
func validateManifest(task domain.Task, inputs []domain.GitInputResult,
	manifest *domain.IntegrationManifest) error {

	if len(manifest.InputResults) != len(inputs) {
		return domain.NewError(domain.CodeIntegrationCommitReq,
			"the integration manifest names %d inputs, the task has %d",
			len(manifest.InputResults), len(inputs)).
			WithDetail("manifest_inputs", len(manifest.InputResults)).
			WithDetail("task_inputs", len(inputs))
	}

	declared := make(map[string]bool, len(manifest.InputResults))
	for _, input := range manifest.InputResults {
		if !IsFullSHA(input.HeadCommit) {
			return domain.NewError(domain.CodeInvalidRequest,
				"the integration manifest must use full commit SHAs")
		}
		declared[string(input.RunID)] = true
	}
	for _, input := range inputs {
		if !declared[string(input.RunID)] {
			return domain.NewError(domain.CodeIntegrationCommitReq,
				"the integration manifest does not name the input run %s", input.RunID).
				WithDetail("run_id", string(input.RunID))
		}
	}

	if !IsFullSHA(manifest.TargetBaseCommit) {
		return domain.NewError(domain.CodeInvalidRequest,
			"the integration manifest must use a full target base SHA")
	}
	if !IsFullSHA(manifest.IntegrationCommit) {
		return domain.NewError(domain.CodeInvalidRequest,
			"the integration manifest must use a full integration commit SHA")
	}
	if !manifest.Verification.Valid() {
		return domain.NewError(domain.CodeInvalidRequest,
			"the integration manifest has an unknown verification level %q",
			manifest.Verification)
	}
	return nil
}

// ValidateGitResult validates the Git result reported by a run.
//
// The validation is server side: it checks the profile, the issued result
// ref, the base snapshot, the SHA format, the uniqueness of the ref, the
// delivery and the bundle artifact. It never claims that the commit is
// fetchable or that the ancestry holds (SPEC §26 GIT-003, GIT-009).
func (s *Service) ValidateGitResult(ctx context.Context, tx pgx.Tx,
	run domain.Run, result *domain.GitResult) error {

	if result == nil {
		return domain.NewError(domain.CodeGitResultRequired,
			"the task requires a Git result")
	}
	if run.GitHandoff == nil {
		return domain.NewError(domain.CodeGitResultRequired,
			"the run has no Git handoff")
	}
	handoff := *run.GitHandoff

	if result.GitProfileID != handoff.GitProfileID {
		return domain.NewError(domain.CodeGitRemoteForbidden,
			"the result uses another Git profile").
			WithDetail("expected_profile_id", string(handoff.GitProfileID)).
			WithDetail("reported_profile_id", string(result.GitProfileID))
	}
	if result.ResultRef != handoff.ResultRef {
		return domain.NewError(domain.CodeGitRefConflict,
			"the result uses another result ref").
			WithDetail("expected_result_ref", handoff.ResultRef).
			WithDetail("reported_result_ref", result.ResultRef)
	}
	if result.BaseCommit != handoff.BaseCommit {
		return domain.NewError(domain.CodeGitBaseMismatch,
			"the result base does not match the snapshot of the run").
			WithDetail("expected_base_commit", handoff.BaseCommit).
			WithDetail("reported_base_commit", result.BaseCommit)
	}
	if result.TargetBranch != handoff.TargetBranch {
		return domain.NewError(domain.CodeGitRemoteForbidden,
			"the result targets another branch").
			WithDetail("expected_target_branch", handoff.TargetBranch).
			WithDetail("reported_target_branch", result.TargetBranch)
	}
	if !IsFullSHA(result.HeadCommit) {
		return domain.NewError(domain.CodeInvalidRequest,
			"the result head must be a full commit SHA")
	}
	// A result that does not change the base commit is not a result: the
	// worker has to publish the commit of its work.
	if handoff.BaseCommit != "" && result.HeadCommit == handoff.BaseCommit {
		return domain.NewError(domain.CodeInvalidRequest,
			"the result does not change the base commit of the run").
			WithDetail("base_commit", handoff.BaseCommit)
	}
	if handoff.BaseCommit != "" && !IsFullSHA(handoff.BaseCommit) {
		return domain.NewError(domain.CodeInvalidRequest,
			"the base commit of the run must be a full commit SHA")
	}

	switch result.Delivery {
	case domain.GitDeliveryRemote:
		if result.BundleArtifactID != nil {
			return domain.NewError(domain.CodeInvalidRequest,
				"a remote delivery must not reference a bundle artifact")
		}
	case domain.GitDeliveryBundle:
		if result.BundleArtifactID == nil {
			return domain.NewError(domain.CodeInvalidRequest,
				"a bundle delivery requires a bundle artifact")
		}
		if err := s.validateBundle(ctx, tx, run.ID, *result.BundleArtifactID); err != nil {
			return err
		}
	default:
		return domain.NewError(domain.CodeInvalidRequest,
			"unknown Git delivery %q", result.Delivery)
	}

	if !result.Verification.Valid() {
		return domain.NewError(domain.CodeInvalidRequest,
			"unknown verification level %q", result.Verification)
	}

	// A result ref belongs to exactly one run of the profile.
	existing, err := s.git.ByResultRefTx(ctx, tx, result.GitProfileID, result.ResultRef)
	if err == nil && existing.RunID != run.ID {
		return domain.NewError(domain.CodeGitRefConflict,
			"the result ref is already used by run %s", existing.RunID).
			WithDetail("existing_run_id", string(existing.RunID))
	}
	if err != nil && !errors.Is(err, domain.ErrNotFound) {
		return err
	}

	return nil
}

// validateBundle checks that the bundle artifact belongs to the same run and
// is finalized.
func (s *Service) validateBundle(ctx context.Context, tx pgx.Tx,
	runID domain.RunID, artifactID domain.ArtifactID) error {

	var (
		ownerRun domain.RunID
		state    string
	)
	err := tx.QueryRow(ctx,
		`SELECT run_id, state FROM artifacts WHERE id = $1`, artifactID).
		Scan(&ownerRun, &state)
	if errors.Is(err, pgx.ErrNoRows) {
		return domain.NewError(domain.CodeNotFound,
			"the bundle artifact %s does not exist", artifactID)
	}
	if err != nil {
		return fmt.Errorf("githandoff: read bundle artifact: %w", err)
	}
	if ownerRun != runID {
		return domain.NewError(domain.CodeForbidden,
			"the bundle artifact belongs to another run").
			WithDetail("owning_run_id", string(ownerRun))
	}
	if state != domain.ArtifactStateFinalized {
		return domain.NewError(domain.CodeArtifactNotFinalized,
			"the bundle artifact is not finalized")
	}
	return nil
}

// SaveResult stores the Git result manifest of a run.
func (s *Service) SaveResult(ctx context.Context, tx pgx.Tx,
	run domain.Run, result *domain.GitResult) error {

	_, err := s.git.Save(ctx, tx, gitstore.Manifest{
		RunID:          run.ID,
		GitProfileID:   result.GitProfileID,
		Delivery:       result.Delivery,
		BaseCommit:     result.BaseCommit,
		HeadCommit:     result.HeadCommit,
		ResultRef:      result.ResultRef,
		TargetBranch:   result.TargetBranch,
		BundleArtifact: result.BundleArtifactID,
		InputResults:   result.InputResults,
		Integration:    result.Integration,
		Checks:         result.Checks,
		Verification:   result.Verification,
	})
	if err != nil {
		if gitstore.IsUniqueViolation(err) {
			return domain.NewError(domain.CodeGitRefConflict,
				"the result ref is already used")
		}
		return err
	}
	return nil
}

// profile returns the Git profile of a project.
func (s *Service) profile(ctx context.Context, tx pgx.Tx, projectID domain.ProjectID,
	profileID domain.GitProfileID) (domain.GitProfile, error) {

	var (
		profiles []domain.GitProfile
		err      error
	)
	if tx == nil {
		profiles, err = s.auth.GitProfilesByProject(ctx, projectID)
	} else {
		profiles, err = s.auth.GitProfilesByProjectTx(ctx, tx, projectID)
	}
	if err != nil {
		return domain.GitProfile{}, err
	}
	for _, profile := range profiles {
		if profile.ID == profileID {
			return profile, nil
		}
	}
	return domain.GitProfile{}, domain.NewError(domain.CodeGitRemoteForbidden,
		"the Git profile does not belong to the project").
		WithDetail("git_profile_id", string(profileID))
}

// resultRef builds the unique result ref of a run.
//
// The ref contains the task id and the run id, so every new run gets a new
// ref and the ref of a previous run can never be reused (SPEC §26 GIT-002).
func resultRef(profile domain.GitProfile, taskID domain.TaskID,
	runID domain.RunID) (string, error) {

	prefix := profile.ResultRefPrefix
	if prefix == "" {
		prefix = domain.DefaultResultRefPrefix
	}
	if !strings.HasPrefix(prefix, "refs/") {
		return "", domain.NewError(domain.CodeInvalidRequest,
			"the result ref prefix must start with refs/")
	}
	return prefix + string(taskID) + "/" + string(runID), nil
}

// ResultRef returns the result ref of a run for a profile.
func ResultRef(profile domain.GitProfile, taskID domain.TaskID,
	runID domain.RunID) (string, error) {
	return resultRef(profile, taskID, runID)
}

// ValidateManifest checks the registration of an integration manifest.
//
// The manifest may only name the direct dependencies with an accepted Git
// result, and every SHA must be a full commit SHA. The server cannot prove
// the ancestry of the integration commit from a single SHA, so the manifest
// stays self reported until a reviewer or a CI verifies it
// (SPEC §26 GIT-008).
func (s *Service) ValidateManifest(ctx context.Context, tx pgx.Tx,
	task domain.Task, manifest *domain.IntegrationManifest) error {

	if manifest == nil {
		return nil
	}
	if len(manifest.InputResults) == 0 {
		return domain.NewError(domain.CodeIntegrationCommitReq,
			"the integration manifest must name the input runs").
			WithDetail("task_id", string(task.ID))
	}
	if !manifest.Verification.Valid() {
		return domain.NewError(domain.CodeInvalidRequest,
			"the integration manifest has an unknown verification level %q",
			manifest.Verification)
	}
	if !IsFullSHA(manifest.TargetBaseCommit) {
		return domain.NewError(domain.CodeInvalidRequest,
			"the integration manifest must use a full target base SHA")
	}
	if !IsFullSHA(manifest.IntegrationCommit) {
		return domain.NewError(domain.CodeInvalidRequest,
			"the integration manifest must use a full integration commit SHA")
	}
	for _, input := range manifest.InputResults {
		if !IsFullSHA(input.HeadCommit) {
			return domain.NewError(domain.CodeInvalidRequest,
				"the integration manifest must use full commit SHAs")
		}
	}

	inputs, _, err := s.ResolveInputs(ctx, tx, task)
	if err != nil {
		return err
	}
	return validateManifest(task, inputs, manifest)
}
