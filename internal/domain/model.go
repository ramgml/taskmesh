package domain

import "time"

// Task is the description of work and its aggregated state (SPEC §9).
type Task struct {
	ID TaskID `json:"id"`
	// Revision is the lifecycle version: it grows on every successful
	// row change and is the optimistic concurrency token (expected_revision).
	Revision int64 `json:"revision"`
	// ContentRevision is the content identity: it grows only when a
	// content field changes and is the version a run snapshot / review
	// binds to. State-only transitions leave it unchanged.
	ContentRevision      int64                `json:"content_revision"`
	ProjectID            ProjectID            `json:"project_id"`
	ParentTaskID         *TaskID              `json:"parent_task_id,omitempty"`
	Title                string               `json:"title"`
	Instructions         string               `json:"instructions"`
	AcceptanceCriteria   []string             `json:"acceptance_criteria"`
	Status               TaskStatus           `json:"status"`
	Priority             int                  `json:"priority"`
	RequiredCapabilities []Capability         `json:"required_capabilities"`
	ExecutionPolicy      ExecutionPolicy      `json:"execution_policy"`
	ReviewPolicy         ReviewPolicy         `json:"review_policy"`
	WorkspaceMode        WorkspaceMode        `json:"workspace_mode"`
	ExclusiveResources   []string             `json:"exclusive_resources"`
	MaxAttempts          int                  `json:"max_attempts"`
	FailedAttempts       int                  `json:"failed_attempts"`
	LeaseSeconds         int                  `json:"lease_seconds"`
	AvailableAt          time.Time            `json:"available_at"`
	CurrentRunID         *RunID               `json:"current_run_id,omitempty"`
	FencingSeq           FencingToken         `json:"fencing_seq"`
	Context              map[string]any       `json:"context,omitempty"`
	GitProfileID         *GitProfileID        `json:"git_profile_id,omitempty"`
	BaseCommit           string               `json:"base_commit,omitempty"`
	IntegrationManifest  *IntegrationManifest `json:"integration_manifest,omitempty"`
	AssignmentPolicy     AssignmentPolicy     `json:"assignment_policy"`
	PreferredAgentID     *AgentID             `json:"preferred_agent_id,omitempty"`
	PreferredUntil       *time.Time           `json:"preferred_until,omitempty"`
	CreatedBy            AgentID              `json:"created_by"`
	CreatedAt            time.Time            `json:"created_at"`
	UpdatedAt            time.Time            `json:"updated_at"`
}

// Run is a concrete attempt of a task (SPEC §10).
type Run struct {
	ID     RunID  `json:"id"`
	TaskID TaskID `json:"task_id"`
	// TaskRevision is the legacy wire name of the content revision of the
	// task at claim time (TaskSnapshot.ContentRevision), not the lifecycle
	// version.
	TaskRevision int64 `json:"task_revision"`
	// TaskLifecycleRevision is the lifecycle version of the task at claim
	// time (TaskSnapshot.Revision); nil for runs recorded before it was
	// stored.
	TaskLifecycleRevision *int64            `json:"task_lifecycle_revision,omitempty"`
	TaskSnapshot          TaskSnapshot      `json:"task_snapshot"`
	AgentID               AgentID           `json:"agent_id"`
	ClientInstanceID      string            `json:"client_instance_id,omitempty"`
	Attempt               int               `json:"attempt"`
	FencingToken          FencingToken      `json:"fencing_token"`
	Status                RunStatus         `json:"status"`
	LeaseExpiresAt        time.Time         `json:"lease_expires_at"`
	Workspace             *WorkspaceBinding `json:"workspace,omitempty"`
	ContinuationOf        *RunID            `json:"continuation_of,omitempty"`
	ReviewID              *ReviewID         `json:"review_id,omitempty"`
	GitHandoff            *GitHandoff       `json:"git_handoff,omitempty"`
	VerificationLevel     VerificationLevel `json:"verification_level"`
	Result                *RunResult        `json:"result,omitempty"`
	Error                 *RunError         `json:"error,omitempty"`
	Salvaged              *RunSalvaged      `json:"salvaged,omitempty"`
	StartedAt             time.Time         `json:"started_at"`
	FinishedAt            *time.Time        `json:"finished_at,omitempty"`
}

// TaskSnapshot is the immutable revision content captured at claim time.
type TaskSnapshot struct {
	// Revision is the lifecycle version of the task at claim time.
	Revision int64 `json:"revision"`
	// ContentRevision is the immutable content identity of the run.
	ContentRevision      int64           `json:"content_revision"`
	Title                string          `json:"title"`
	Instructions         string          `json:"instructions"`
	AcceptanceCriteria   []string        `json:"acceptance_criteria"`
	RequiredCapabilities []Capability    `json:"required_capabilities"`
	ExecutionPolicy      ExecutionPolicy `json:"execution_policy"`
	ReviewPolicy         ReviewPolicy    `json:"review_policy"`
	WorkspaceMode        WorkspaceMode   `json:"workspace_mode"`
	ExclusiveResources   []string        `json:"exclusive_resources"`
	Context              map[string]any  `json:"context,omitempty"`
}

// WorkspaceBinding is the advisory workspace claim of a run (SPEC §15 WS-001).
type WorkspaceBinding struct {
	HostID           string `json:"host_id"`
	WorkspaceID      string `json:"workspace_id"`
	ClientInstanceID string `json:"client_instance_id,omitempty"`
}

// Key returns the serialization key of the workspace binding.
func (w WorkspaceBinding) Key() string { return w.HostID + "\x00" + w.WorkspaceID }

// RunResult is the structured outcome reported by a run.
type RunResult struct {
	Outcome   string         `json:"outcome"`
	Summary   string         `json:"summary"`
	Checks    []Check        `json:"checks"`
	Artifacts []ArtifactRef  `json:"artifacts"`
	Git       *GitResult     `json:"git,omitempty"`
	Extra     map[string]any `json:"extra,omitempty"`
}

// Check is a single verification performed by the executor.
type Check struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Details string `json:"details,omitempty"`
}

// RunError is a classified run failure.
type RunError struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// RunSalvaged is the Git work of a failed run that the runner published
// anyway.
//
// The block is not an accepted result: the run stays failed, the task status,
// the review semantics and the failure budget do not change (SPEC §26
// GIT-011). It only keeps the code of the attempt reachable through the
// result ref of the run, so the next attempt can build on it.
type RunSalvaged struct {
	// BaseCommit is the base commit of the run.
	BaseCommit string `json:"base_commit"`
	// HeadCommit is the published head of the work.
	HeadCommit string `json:"head_commit"`
	// ResultRef is the result ref of the run.
	ResultRef string `json:"result_ref"`
	// Delivery is remote or bundle.
	Delivery string `json:"delivery"`
	// BundleArtifactID is the finalized bundle of a bundle delivery.
	BundleArtifactID *ArtifactID `json:"bundle_artifact_id,omitempty"`
}

// Empty reports whether the block carries no salvage at all.
//
// An empty block is not a salvage: a client without the work of the attempt
// reports a plain failure (SPEC §26 GIT-011).
func (s RunSalvaged) Empty() bool {
	return s.BaseCommit == "" && s.HeadCommit == "" && s.ResultRef == "" &&
		s.Delivery == "" && s.BundleArtifactID == nil
}

// ArtifactRef references a finalized artifact (SPEC §25 ART-004).
type ArtifactRef struct {
	ArtifactID ArtifactID `json:"artifact_id"`
	RunID      RunID      `json:"run_id"`
	Name       string     `json:"name"`
	MediaType  string     `json:"media_type"`
	Size       int64      `json:"size"`
	SHA256     string     `json:"sha256"`
}

// Artifact is an immutable stored artifact.
type Artifact struct {
	ID        ArtifactID `json:"id"`
	RunID     RunID      `json:"run_id"`
	ProjectID ProjectID  `json:"project_id"`
	Name      string     `json:"name"`
	MediaType string     `json:"media_type"`
	Size      int64      `json:"size"`
	SHA256    string     `json:"sha256"`
	State     string     `json:"state"`
	CreatedAt time.Time  `json:"created_at"`
}

// Artifact states.
const (
	ArtifactStateStaged    = "staged"
	ArtifactStateFinalized = "finalized"
)

// GitHandoff is the immutable Git snapshot allocated for a run.
type GitHandoff struct {
	GitProfileID GitProfileID `json:"git_profile_id"`
	SourceRemote string       `json:"source_remote"`
	ResultRemote string       `json:"result_remote"`
	TargetBranch string       `json:"target_branch"`
	ResultRef    string       `json:"result_ref"`
	BaseCommit   string       `json:"base_commit"`
	Delivery     string       `json:"delivery"`
}

// Git deliveries from SPEC §26.
const (
	GitDeliveryRemote = "remote"
	GitDeliveryBundle = "bundle"
)

// GitResult is the Git outcome reported by a run.
type GitResult struct {
	Kind             string               `json:"kind"`
	Delivery         string               `json:"delivery"`
	GitProfileID     GitProfileID         `json:"git_profile_id"`
	BaseCommit       string               `json:"base_commit"`
	HeadCommit       string               `json:"head_commit"`
	ResultRef        string               `json:"result_ref"`
	TargetBranch     string               `json:"target_branch"`
	BundleArtifactID *ArtifactID          `json:"bundle_artifact_id,omitempty"`
	InputResults     []GitInputResult     `json:"input_results,omitempty"`
	Integration      *IntegrationManifest `json:"integration,omitempty"`
	Checks           []string             `json:"checks,omitempty"`
	Verification     VerificationLevel    `json:"verification"`
}

// GitInputResult references an accepted Git result of a dependency.
type GitInputResult struct {
	RunID      RunID  `json:"run_id"`
	HeadCommit string `json:"head_commit"`
}

// IntegrationManifest is the self-reported manifest of a multi-input
// integration commit (SPEC §26 GIT-008).
type IntegrationManifest struct {
	InputResults      []GitInputResult  `json:"input_results"`
	TargetBaseCommit  string            `json:"target_base_commit"`
	IntegrationCommit string            `json:"integration_commit"`
	Checks            []string          `json:"checks"`
	Verification      VerificationLevel `json:"verification"`
}

// Review is an immutable review record (SPEC §26.2).
type Review struct {
	ID     ReviewID `json:"id"`
	TaskID TaskID   `json:"task_id"`
	RunID  RunID    `json:"run_id"`
	// TaskRevision is the content revision checked by the reviewer
	// (Run.TaskRevision / TaskSnapshot.ContentRevision) under the legacy
	// wire name.
	TaskRevision int64 `json:"task_revision"`
	// ContentRevision is the explicit alias of TaskRevision: the same
	// content token, always equal to it. There is no separate column;
	// it is set from TaskRevision on every read and save.
	ContentRevision int64           `json:"content_revision"`
	HeadCommit      string          `json:"head_commit,omitempty"`
	ReviewerID      AgentID         `json:"reviewer_id"`
	Decision        ReviewDecision  `json:"decision"`
	Summary         string          `json:"summary"`
	Findings        []ReviewFinding `json:"findings"`
	// ResolvedFindingIDs lists the findings of the latest previous
	// changes_requested review of the same task that this review closes
	// (SPEC §26.2 FIND-014). It is always present as an array.
	ResolvedFindingIDs []ReviewFindingID `json:"resolved_finding_ids"`
	CreatedAt          time.Time         `json:"created_at"`
}

// ReviewDecision is the outcome of a review.
type ReviewDecision string

// Review decisions from SPEC §26.2.
const (
	ReviewDecisionApproved         ReviewDecision = "approved"
	ReviewDecisionChangesRequested ReviewDecision = "changes_requested"
)

// ReviewFinding is a single structured review remark.
type ReviewFinding struct {
	ID       ReviewFindingID `json:"id"`
	Severity string          `json:"severity"`
	Path     string          `json:"path,omitempty"`
	Line     int             `json:"line,omitempty"`
	Body     string          `json:"body"`
	Required bool            `json:"required"`
}

// TaskComment is an immutable short message in the context of a task
// (SPEC §9.4). It is a conversation record, not a lifecycle transition:
// creating one never changes the task status, a run or a review. The
// optional run/review/finding links are navigation only; a finding link
// is valid only together with the review that owns the finding.
type TaskComment struct {
	ID        CommentID        `json:"id"`
	TaskID    TaskID           `json:"task_id"`
	AuthorID  AgentID          `json:"author_id"`
	RunID     *RunID           `json:"run_id,omitempty"`
	ReviewID  *ReviewID        `json:"review_id,omitempty"`
	FindingID *ReviewFindingID `json:"finding_id,omitempty"`
	Body      string           `json:"body"`
	CreatedAt time.Time        `json:"created_at"`
}

// GitProfile is a registered Git remote profile of a project (SPEC §26 GIT-001).
type GitProfile struct {
	ID              GitProfileID `json:"id"`
	ProjectID       ProjectID    `json:"project_id"`
	Name            string       `json:"name"`
	SourceRemote    string       `json:"source_remote"`
	ResultRemote    string       `json:"result_remote"`
	TargetBranch    string       `json:"target_branch"`
	ResultRefPrefix string       `json:"result_ref_prefix"`
	AllowedHosts    []string     `json:"allowed_hosts"`
}

// DefaultResultRefPrefix is the default allowed prefix for result refs.
const DefaultResultRefPrefix = "refs/heads/taskmesh/"

// Project is an authorization boundary.
type Project struct {
	ID        ProjectID `json:"id"`
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// Agent is a registered logical identity.
type Agent struct {
	ID           AgentID      `json:"id"`
	ProjectID    ProjectID    `json:"project_id"`
	Name         string       `json:"name"`
	Scopes       []Scope      `json:"scopes"`
	Capabilities []Capability `json:"capabilities"`
	TokenHash    string       `json:"-"`
	RevokedAt    *time.Time   `json:"revoked_at,omitempty"`
	CreatedAt    time.Time    `json:"created_at"`
}
