package domain

import "time"

// ExecutionPolicy constrains which executors may run a task.
type ExecutionPolicy string

// Execution policies from SPEC §17.
const (
	// ExecutionPolicyAny allows universal MCP/HTTP clients and managed runners.
	ExecutionPolicyAny ExecutionPolicy = "any"
	// ExecutionPolicyManaged requires a runner with process control.
	ExecutionPolicyManaged ExecutionPolicy = "managed"
)

// ReviewPolicy determines whether a successful run requires review.
type ReviewPolicy string

// Review policies from SPEC §18.
const (
	ReviewPolicyNone     ReviewPolicy = "none"
	ReviewPolicyRequired ReviewPolicy = "required"
)

// WorkspaceMode declares the workspace access the task requires.
type WorkspaceMode string

// Workspace modes from SPEC §15.
const (
	WorkspaceModeNone  WorkspaceMode = "none"
	WorkspaceModeRead  WorkspaceMode = "read"
	WorkspaceModeWrite WorkspaceMode = "write"
)

// AssignmentPolicy controls which agent may claim a task.
type AssignmentPolicy string

// Assignment policies from SPEC §26 REWORK-003.
const (
	// AssignmentPolicyAny allows any compatible agent.
	AssignmentPolicyAny AssignmentPolicy = "any"
	// AssignmentPolicyPreferOriginal prefers the original agent until the
	// preference deadline expires.
	AssignmentPolicyPreferOriginal AssignmentPolicy = "prefer_original"
	// AssignmentPolicyOriginalOnly restricts the task to the original agent.
	AssignmentPolicyOriginalOnly AssignmentPolicy = "original_only"
)

// VerificationLevel describes how strongly a result was verified.
type VerificationLevel string

// Verification levels from SPEC §18.
const (
	// VerificationSelfReported is the level of a universal client result.
	VerificationSelfReported VerificationLevel = "self_reported"
	// VerificationRunnerAttested is claimed by a managed runner.
	VerificationRunnerAttested VerificationLevel = "runner_attested"
)

// LockMode is the kind of a workspace lock.
type LockMode string

// Workspace lock modes from SPEC §15 WS-003.
const (
	LockModeRead  LockMode = "read"
	LockModeWrite LockMode = "write"
)

// Scope is an authorization scope of an agent identity.
type Scope string

// Authorization scopes from SPEC §23 SEC-002.
const (
	ScopeTasksRead      Scope = "tasks:read"
	ScopeTasksCreate    Scope = "tasks:create"
	ScopeTasksExecute   Scope = "tasks:execute"
	ScopeTasksComment   Scope = "tasks:comment"
	ScopeReview         Scope = "review"
	ScopeAdministration Scope = "administration"
)

// Capability is a capability proven by an agent identity.
type Capability string

// Capabilities known by the baseline.
const (
	// CapabilityManagedExecution is claimed by managed runners only.
	CapabilityManagedExecution Capability = "managed_execution"
	// CapabilityHTTP marks an identity able to use large artifacts over HTTP.
	CapabilityHTTP Capability = "http"
	// CapabilityWorker marks an identity that implements tasks.
	// A task may require it so a tester runner does not claim worker work.
	CapabilityWorker Capability = "worker"
	// CapabilityTester marks an identity that independently verifies tasks.
	// A task may require it so a worker runner does not claim test work.
	CapabilityTester Capability = "tester"
)

// AllExecutionPolicies returns every execution policy.
func AllExecutionPolicies() []ExecutionPolicy {
	return []ExecutionPolicy{ExecutionPolicyAny, ExecutionPolicyManaged}
}

// AllReviewPolicies returns every review policy.
func AllReviewPolicies() []ReviewPolicy {
	return []ReviewPolicy{ReviewPolicyNone, ReviewPolicyRequired}
}

// AllWorkspaceModes returns every workspace mode.
func AllWorkspaceModes() []WorkspaceMode {
	return []WorkspaceMode{WorkspaceModeNone, WorkspaceModeRead, WorkspaceModeWrite}
}

// AllAssignmentPolicies returns every assignment policy.
func AllAssignmentPolicies() []AssignmentPolicy {
	return []AssignmentPolicy{
		AssignmentPolicyAny,
		AssignmentPolicyPreferOriginal,
		AssignmentPolicyOriginalOnly,
	}
}

// AllVerificationLevels returns every verification level.
func AllVerificationLevels() []VerificationLevel {
	return []VerificationLevel{
		VerificationSelfReported,
		VerificationRunnerAttested,
	}
}

// AllScopes returns every authorization scope.
func AllScopes() []Scope {
	return []Scope{
		ScopeTasksRead,
		ScopeTasksCreate,
		ScopeTasksExecute,
		ScopeTasksComment,
		ScopeReview,
		ScopeAdministration,
	}
}

// AllCapabilities returns every known capability.
func AllCapabilities() []Capability {
	return []Capability{
		CapabilityManagedExecution,
		CapabilityHTTP,
		CapabilityWorker,
		CapabilityTester,
	}
}

// Valid reports whether the execution policy is known.
func (p ExecutionPolicy) Valid() bool {
	return p == ExecutionPolicyAny || p == ExecutionPolicyManaged
}

// Valid reports whether the review policy is known.
func (p ReviewPolicy) Valid() bool {
	return p == ReviewPolicyNone || p == ReviewPolicyRequired
}

// Valid reports whether the workspace mode is known.
func (m WorkspaceMode) Valid() bool {
	switch m {
	case WorkspaceModeNone, WorkspaceModeRead, WorkspaceModeWrite:
		return true
	default:
		return false
	}
}

// RequiresWorkspace reports whether the task must be bound to a workspace.
func (m WorkspaceMode) RequiresWorkspace() bool {
	return m == WorkspaceModeRead || m == WorkspaceModeWrite
}

// Valid reports whether the assignment policy is known.
func (p AssignmentPolicy) Valid() bool {
	switch p {
	case AssignmentPolicyAny, AssignmentPolicyPreferOriginal, AssignmentPolicyOriginalOnly:
		return true
	default:
		return false
	}
}

// Valid reports whether the verification level is known.
func (v VerificationLevel) Valid() bool {
	return v == VerificationSelfReported || v == VerificationRunnerAttested
}

// Valid reports whether the scope is known.
func (s Scope) Valid() bool {
	for _, known := range AllScopes() {
		if s == known {
			return true
		}
	}
	return false
}

// Valid reports whether the capability is known.
func (c Capability) Valid() bool {
	for _, known := range AllCapabilities() {
		if c == known {
			return true
		}
	}
	return false
}

// AssignmentDecision describes whether an agent may claim a task under the
// assignment policy (SPEC §13 CLAIM-011).
type AssignmentDecision struct {
	// Allowed reports whether the claim may proceed.
	Allowed bool
	// Reason explains a denial.
	Reason ErrorCode
	// PreferredUntil is the deadline of an exclusive preference.
	PreferredUntil *time.Time
}

// EvaluateAssignment applies the assignment policy of a task for a candidate
// agent at the given server time.
//
// Rules:
//   - original_only: only the original agent may claim;
//   - prefer_original: the original agent has an exclusive preference until
//     the deadline, after which any compatible agent may claim;
//   - any: every compatible agent may claim.
func EvaluateAssignment(policy AssignmentPolicy, preferredAgentID AgentID,
	preferredUntil *time.Time, candidate AgentID, now time.Time) AssignmentDecision {

	switch policy {
	case AssignmentPolicyOriginalOnly:
		if candidate != preferredAgentID {
			return AssignmentDecision{
				Allowed: false,
				Reason:  CodeAssignmentRestricted,
			}
		}
		return AssignmentDecision{Allowed: true}

	case AssignmentPolicyPreferOriginal:
		if preferredUntil != nil && now.Before(*preferredUntil) && candidate != preferredAgentID {
			return AssignmentDecision{
				Allowed:        false,
				Reason:         CodeAssignmentRestricted,
				PreferredUntil: preferredUntil,
			}
		}
		return AssignmentDecision{Allowed: true, PreferredUntil: preferredUntil}

	case AssignmentPolicyAny, "":
		return AssignmentDecision{Allowed: true}
	}

	return AssignmentDecision{Allowed: true}
}
