package domain

// TaskStatus is the aggregated state of a task.
type TaskStatus string

// Task statuses from SPEC §11.1.
const (
	TaskStatusPending   TaskStatus = "pending"
	TaskStatusReady     TaskStatus = "ready"
	TaskStatusRunning   TaskStatus = "running"
	TaskStatusBlocked   TaskStatus = "blocked"
	TaskStatusReview    TaskStatus = "review"
	TaskStatusDone      TaskStatus = "done"
	TaskStatusFailed    TaskStatus = "failed"
	TaskStatusCancelled TaskStatus = "cancelled"
)

// AllTaskStatuses returns every task status.
func AllTaskStatuses() []TaskStatus {
	return []TaskStatus{
		TaskStatusPending,
		TaskStatusReady,
		TaskStatusRunning,
		TaskStatusBlocked,
		TaskStatusReview,
		TaskStatusDone,
		TaskStatusFailed,
		TaskStatusCancelled,
	}
}

// String renders the status value.
func (s TaskStatus) String() string { return string(s) }

// IsTerminal reports whether the status is a final state of a task.
func (s TaskStatus) IsTerminal() bool {
	switch s {
	case TaskStatusDone, TaskStatusFailed, TaskStatusCancelled:
		return true
	default:
		return false
	}
}

// IsActive reports whether the task currently owns an active run.
func (s TaskStatus) IsActive() bool { return s == TaskStatusRunning }

// RunStatus is the state of a single attempt.
type RunStatus string

// Run statuses from SPEC §11.2.
const (
	RunStatusActive    RunStatus = "active"
	RunStatusSucceeded RunStatus = "succeeded"
	RunStatusFailed    RunStatus = "failed"
	RunStatusBlocked   RunStatus = "blocked"
	RunStatusReleased  RunStatus = "released"
	RunStatusExpired   RunStatus = "expired"
	RunStatusCancelled RunStatus = "cancelled"
)

// AllRunStatuses returns every run status.
func AllRunStatuses() []RunStatus {
	return []RunStatus{
		RunStatusActive,
		RunStatusSucceeded,
		RunStatusFailed,
		RunStatusBlocked,
		RunStatusReleased,
		RunStatusExpired,
		RunStatusCancelled,
	}
}

// String renders the status value.
func (s RunStatus) String() string { return string(s) }

// IsActive reports whether the run is still the current owner of the task.
func (s RunStatus) IsActive() bool { return s == RunStatusActive }

// IsTerminal reports whether the run has left the active state.
func (s RunStatus) IsTerminal() bool { return s != RunStatusActive }

// TaskTransition describes an allowed task status transition.
type TaskTransition struct {
	From TaskStatus
	To   TaskStatus
}

// taskTransitions enumerates allowed task transitions from SPEC §11.3.
//
// The list is intentionally explicit: transitions are state machine rules,
// not ad-hoc conditions scattered across the code base.
var taskTransitions = map[TaskStatus][]TaskStatus{
	TaskStatusPending: {
		TaskStatusReady,
		TaskStatusBlocked,
		TaskStatusCancelled,
	},
	TaskStatusReady: {
		TaskStatusRunning,
		TaskStatusPending,
		TaskStatusBlocked,
		TaskStatusCancelled,
	},
	TaskStatusRunning: {
		TaskStatusDone,
		TaskStatusReview,
		TaskStatusReady,
		TaskStatusFailed,
		TaskStatusBlocked,
		TaskStatusCancelled,
	},
	TaskStatusBlocked: {
		TaskStatusPending,
		TaskStatusReady,
		TaskStatusCancelled,
	},
	TaskStatusReview: {
		TaskStatusDone,
		TaskStatusReady,
		TaskStatusCancelled,
	},
	TaskStatusFailed: {
		TaskStatusPending,
		TaskStatusReady,
	},
	TaskStatusCancelled: {
		TaskStatusPending,
		TaskStatusReady,
	},
	TaskStatusDone: {},
}

// CanTransition reports whether a task may move from one status to another.
func CanTransition(from, to TaskStatus) bool {
	for _, allowed := range taskTransitions[from] {
		if allowed == to {
			return true
		}
	}
	return false
}

// AllowedTransitions returns the statuses reachable from the given status.
func AllowedTransitions(from TaskStatus) []TaskStatus {
	allowed := taskTransitions[from]
	out := make([]TaskStatus, len(allowed))
	copy(out, allowed)
	return out
}

// ValidateTransition returns an invalid_state error when the transition is
// not permitted.
func ValidateTransition(from, to TaskStatus) error {
	if CanTransition(from, to) {
		return nil
	}
	return NewError(CodeInvalidState,
		"transition from %q to %q is not allowed", from, to)
}

// runTerminalStatuses lists the statuses a run may leave the active state to.
var runTerminalStatuses = map[RunStatus]bool{
	RunStatusSucceeded: true,
	RunStatusFailed:    true,
	RunStatusBlocked:   true,
	RunStatusReleased:  true,
	RunStatusExpired:   true,
	RunStatusCancelled: true,
}

// CanTerminateRun reports whether the run may leave the active state towards
// the given status.
func CanTerminateRun(to RunStatus) bool { return runTerminalStatuses[to] }

// IsViableDependencyStatus reports whether a dependency in this status still
// allows the dependent task to succeed (SPEC §12 DEP-001).
func IsViableDependencyStatus(s TaskStatus) bool {
	switch s {
	case TaskStatusPending, TaskStatusReady, TaskStatusRunning,
		TaskStatusBlocked, TaskStatusReview:
		return true
	default:
		return false
	}
}
