// Package domain contains TaskMesh business primitives: identifiers,
// enumerations, state transition rules and stable error codes.
//
// The package MUST NOT depend on HTTP, MCP or PostgreSQL.
package domain

import (
	"fmt"
	"strings"

	"github.com/google/uuid"
)

// Identifier types used across TaskMesh. Distinct types prevent mixing up
// resource identifiers at compile time.
type (
	// ProjectID identifies a project (authorization boundary).
	ProjectID string
	// AgentID identifies a registered agent identity.
	AgentID string
	// TaskID identifies a task.
	TaskID string
	// RunID identifies a run (an attempt of a task).
	RunID string
	// ArtifactID identifies an immutable artifact.
	ArtifactID string
	// ReviewID identifies a review record.
	ReviewID string
	// ReviewFindingID identifies a finding inside a review.
	ReviewFindingID string
	// CommentID identifies a task comment.
	CommentID string
	// GitProfileID identifies a registered Git remote profile of a project.
	GitProfileID string
	// RequestKey is a client supplied idempotency key.
	RequestKey string
)

// FencingToken is the monotonically increasing ownership token of a task.
type FencingToken int64

// NewProjectID generates a new random project identifier.
func NewProjectID() ProjectID { return ProjectID(newUUID()) }

// NewAgentID generates a new random agent identifier.
func NewAgentID() AgentID { return AgentID(newUUID()) }

// NewTaskID generates a new random task identifier.
func NewTaskID() TaskID { return TaskID(newUUID()) }

// NewRunID generates a new random run identifier.
func NewRunID() RunID { return RunID(newUUID()) }

// NewArtifactID generates a new random artifact identifier.
func NewArtifactID() ArtifactID { return ArtifactID(newUUID()) }

// NewReviewID generates a new random review identifier.
func NewReviewID() ReviewID { return ReviewID(newUUID()) }

// NewReviewFindingID generates a new random review finding identifier.
func NewReviewFindingID() ReviewFindingID { return ReviewFindingID(newUUID()) }

// NewCommentID generates a new random task comment identifier.
func NewCommentID() CommentID { return CommentID(newUUID()) }

func newUUID() string { return uuid.NewString() }

// ParseProjectID validates and normalizes a project identifier.
func ParseProjectID(s string) (ProjectID, error) { return parseID[ProjectID]("project", s) }

// ParseAgentID validates and normalizes an agent identifier.
func ParseAgentID(s string) (AgentID, error) { return parseID[AgentID]("agent", s) }

// ParseTaskID validates and normalizes a task identifier.
func ParseTaskID(s string) (TaskID, error) { return parseID[TaskID]("task", s) }

// ParseRunID validates and normalizes a run identifier.
func ParseRunID(s string) (RunID, error) { return parseID[RunID]("run", s) }

// ParseArtifactID validates and normalizes an artifact identifier.
func ParseArtifactID(s string) (ArtifactID, error) {
	return parseID[ArtifactID]("artifact", s)
}

// ParseReviewID validates and normalizes a review identifier.
func ParseReviewID(s string) (ReviewID, error) { return parseID[ReviewID]("review", s) }

// ParseCommentID validates and normalizes a task comment identifier.
func ParseCommentID(s string) (CommentID, error) { return parseID[CommentID]("comment", s) }

// ParseReviewFindingID validates and normalizes a review finding identifier.
func ParseReviewFindingID(s string) (ReviewFindingID, error) {
	return parseID[ReviewFindingID]("finding", s)
}

// NewGitProfileID generates a new random Git profile identifier.
func NewGitProfileID() GitProfileID { return GitProfileID(newUUID()) }

// ParseGitProfileID validates and normalizes a Git profile identifier.
func ParseGitProfileID(s string) (GitProfileID, error) {
	return parseID[GitProfileID]("git_profile", s)
}

// ParseRequestKey validates a client supplied request key.
func ParseRequestKey(s string) (RequestKey, error) {
	key := RequestKey(strings.TrimSpace(s))
	if key == "" {
		return "", fmt.Errorf("%w: request key must not be empty", ErrInvalidState)
	}
	if len(key) > 200 {
		return "", fmt.Errorf("%w: request key exceeds 200 characters", ErrInvalidState)
	}
	return key, nil
}

type idKind interface {
	~string
}

func parseID[T idKind](kind, s string) (T, error) {
	trimmed := strings.TrimSpace(s)
	if trimmed == "" {
		return "", fmt.Errorf("%w: %s id must not be empty", ErrInvalidState, kind)
	}
	parsed, err := uuid.Parse(trimmed)
	if err != nil {
		return "", fmt.Errorf("%w: %s id %q is not a valid UUID", ErrInvalidState, kind, trimmed)
	}
	return T(parsed.String()), nil
}

// String renders the raw identifier value.
func (id ProjectID) String() string { return string(id) }

// String renders the raw identifier value.
func (id AgentID) String() string { return string(id) }

// String renders the raw identifier value.
func (id TaskID) String() string { return string(id) }

// String renders the raw identifier value.
func (id RunID) String() string { return string(id) }

// String renders the raw identifier value.
func (id ArtifactID) String() string { return string(id) }

// String renders the raw identifier value.
func (id ReviewID) String() string { return string(id) }

// String renders the raw identifier value.
func (id ReviewFindingID) String() string { return string(id) }

// String renders the raw identifier value.
func (id CommentID) String() string { return string(id) }

// String renders the raw identifier value.
func (id GitProfileID) String() string { return string(id) }

// String renders the raw identifier value.
func (k RequestKey) String() string { return string(k) }

// Zero reports whether the identifier is empty.
func (id ProjectID) Zero() bool { return id == "" }

// Zero reports whether the identifier is empty.
func (id AgentID) Zero() bool { return id == "" }

// Zero reports whether the identifier is empty.
func (id TaskID) Zero() bool { return id == "" }

// Zero reports whether the identifier is empty.
func (id RunID) Zero() bool { return id == "" }

// Zero reports whether the identifier is empty.
func (id ArtifactID) Zero() bool { return id == "" }

// Zero reports whether the identifier is empty.
func (id CommentID) Zero() bool { return id == "" }
