package testkit

import (
	"context"
	"encoding/json"
	"time"
)

// The helpers in this file seed TaskMesh state through the administrative
// pool. They are additive: existing testkit behaviour is unchanged.

// ProjectSeed describes a TaskMesh project.
type ProjectSeed struct {
	ID   string
	Name string
}

// SeedProject inserts a project.
func (h *Harness) SeedProject(seed ProjectSeed) {
	h.t.Helper()
	h.Exec(`INSERT INTO projects (id, name) VALUES ($1, $2)`, seed.ID, seed.Name)
}

// GitProfileSeed describes a project Git profile.
type GitProfileSeed struct {
	ID           string
	ProjectID    string
	Name         string
	SourceRemote string
	ResultRemote string
	TargetBranch string
}

// SeedGitProfile inserts a project Git profile with sensible defaults.
func (h *Harness) SeedGitProfile(seed GitProfileSeed) {
	h.t.Helper()
	if seed.Name == "" {
		seed.Name = "default"
	}
	if seed.SourceRemote == "" {
		seed.SourceRemote = "ssh://git@example.invalid/source.git"
	}
	if seed.ResultRemote == "" {
		seed.ResultRemote = seed.SourceRemote
	}
	if seed.TargetBranch == "" {
		seed.TargetBranch = "main"
	}
	h.Exec(`INSERT INTO project_git_profiles
		(id, project_id, name, source_remote, result_remote, target_branch)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		seed.ID, seed.ProjectID, seed.Name, seed.SourceRemote, seed.ResultRemote, seed.TargetBranch)
}

// AgentSeed describes a TaskMesh agent.
type AgentSeed struct {
	ID        string
	ProjectID string
	Name      string
}

// SeedAgent inserts an agent.
func (h *Harness) SeedAgent(seed AgentSeed) {
	h.t.Helper()
	if seed.Name == "" {
		seed.Name = "agent-" + seed.ID
	}
	h.Exec(`INSERT INTO agents (id, project_id, name, token_hash)
		VALUES ($1, $2, $3, $4)`, seed.ID, seed.ProjectID, seed.Name, "hash-"+seed.ID)
}

// TaskSeed describes a TaskMesh task.
type TaskSeed struct {
	ID           string
	ProjectID    string
	Title        string
	Status       string
	ReviewPolicy string
	Revision     int64
	// ContentRevision defaults to Revision when zero (the pre-split
	// legacy mapping of migration 00005).
	ContentRevision int64
	UpdatedAt       time.Time
	CurrentRunID    string
	BaseCommit      string
}

// SeedTask inserts a task.
func (h *Harness) SeedTask(seed TaskSeed) {
	h.t.Helper()
	if seed.Title == "" {
		seed.Title = "task " + seed.ID
	}
	if seed.ReviewPolicy == "" {
		seed.ReviewPolicy = "none"
	}
	if seed.Revision == 0 {
		seed.Revision = 1
	}
	if seed.ContentRevision == 0 {
		seed.ContentRevision = seed.Revision
	}
	if seed.UpdatedAt.IsZero() {
		seed.UpdatedAt = time.Now().UTC()
	}
	var currentRunID, baseCommit any
	if seed.CurrentRunID != "" {
		currentRunID = seed.CurrentRunID
	}
	if seed.BaseCommit != "" {
		baseCommit = seed.BaseCommit
	}
	h.Exec(`INSERT INTO tasks
		(id, project_id, title, status, review_policy, revision, content_revision, updated_at, current_run_id, base_commit)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)`,
		seed.ID, seed.ProjectID, seed.Title, seed.Status, seed.ReviewPolicy, seed.Revision,
		seed.ContentRevision, seed.UpdatedAt, currentRunID, baseCommit)
}

// RunSeed describes a TaskMesh run.
type RunSeed struct {
	ID           string
	TaskID       string
	AgentID      string
	TaskRevision int64
	Attempt      int32
	Status       string
	StartedAt    time.Time
	FinishedAt   time.Time
	FencingToken int64
}

// SeedRun inserts a run.
func (h *Harness) SeedRun(seed RunSeed) {
	h.t.Helper()
	if seed.TaskRevision == 0 {
		seed.TaskRevision = 1
	}
	if seed.Attempt == 0 {
		seed.Attempt = 1
	}
	if seed.Status == "" {
		seed.Status = "succeeded"
	}
	if seed.FencingToken == 0 {
		seed.FencingToken = 1
	}
	if seed.StartedAt.IsZero() {
		seed.StartedAt = time.Now().UTC()
	}
	var finishedAt any
	if !seed.FinishedAt.IsZero() {
		finishedAt = seed.FinishedAt
	}
	h.Exec(`INSERT INTO task_runs
		(id, task_id, task_revision, task_snapshot, agent_id, attempt, fencing_token,
		 status, lease_expires_at, started_at, finished_at)
		VALUES ($1, $2, $3, '{}'::jsonb, $4, $5, $6, $7, now() + interval '30 minutes', $8, $9)`,
		seed.ID, seed.TaskID, seed.TaskRevision, seed.AgentID, seed.Attempt,
		seed.FencingToken, seed.Status, seed.StartedAt, finishedAt)
}

// GitResultSeed describes a run Git result.
type GitResultSeed struct {
	RunID        string
	GitProfileID string
	BaseCommit   string
	HeadCommit   string
	ResultRef    string
	TargetBranch string
}

// SeedGitResult inserts a run Git result.
func (h *Harness) SeedGitResult(seed GitResultSeed) {
	h.t.Helper()
	if seed.ResultRef == "" {
		seed.ResultRef = "refs/heads/taskmesh/" + seed.RunID
	}
	if seed.TargetBranch == "" {
		seed.TargetBranch = "main"
	}
	h.Exec(`INSERT INTO run_git_results
		(run_id, git_profile_id, delivery, base_commit, head_commit, result_ref, target_branch)
		VALUES ($1, $2, 'remote', $3, $4, $5, $6)`,
		seed.RunID, seed.GitProfileID, seed.BaseCommit, seed.HeadCommit, seed.ResultRef, seed.TargetBranch)
}

// EventSeed describes a TaskMesh audit event.
type EventSeed struct {
	TaskID    string
	RunID     string
	Type      string
	Data      map[string]any
	CreatedAt time.Time
}

// SeedEvent inserts a TaskMesh audit event.
func (h *Harness) SeedEvent(seed EventSeed) {
	h.t.Helper()
	if seed.Data == nil {
		seed.Data = map[string]any{}
	}
	if seed.CreatedAt.IsZero() {
		seed.CreatedAt = time.Now().UTC()
	}
	payload, err := json.Marshal(seed.Data)
	if err != nil {
		h.t.Fatalf("observer testkit: encode event data: %v", err)
	}
	var runID any
	if seed.RunID != "" {
		runID = seed.RunID
	}
	h.Exec(`INSERT INTO task_events (task_id, run_id, type, data, created_at)
		VALUES ($1, $2, $3, $4, $5)`, seed.TaskID, runID, seed.Type, string(payload), seed.CreatedAt)
}

// ConsumerSeed describes an observer consumer.
type ConsumerSeed struct {
	ID               string
	DisplayName      string
	ProjectAllowlist []string
	Disabled         bool
}

// SeedConsumer inserts an observer consumer.
func (h *Harness) SeedConsumer(seed ConsumerSeed) {
	h.t.Helper()
	if seed.DisplayName == "" {
		seed.DisplayName = seed.ID
	}
	allowlist := seed.ProjectAllowlist
	if allowlist == nil {
		allowlist = []string{}
	}
	h.Exec(`INSERT INTO observer.observer_consumers
		(consumer_id, display_name, token_hash, project_allowlist, enabled)
		VALUES ($1, $2, $3, $4, $5)`,
		seed.ID, seed.DisplayName, "hash-"+seed.ID, allowlist, !seed.Disabled)
}

// SubscriptionSeed describes an observer subscription.
type SubscriptionSeed struct {
	ID         string
	ConsumerID string
	ProjectID  string
	EventTypes []string
	Disabled   bool
}

// SeedSubscription inserts an observer subscription.
func (h *Harness) SeedSubscription(seed SubscriptionSeed) {
	h.t.Helper()
	if seed.ID == "" {
		seed.ID = "sub_" + seed.ConsumerID + "_" + seed.ProjectID
	}
	eventTypes := seed.EventTypes
	if eventTypes == nil {
		eventTypes = []string{}
	}
	h.Exec(`INSERT INTO observer.observer_subscriptions
		(subscription_id, consumer_id, project_id, event_types, enabled)
		VALUES ($1, $2, $3, $4, $5)`,
		seed.ID, seed.ConsumerID, seed.ProjectID, eventTypes, !seed.Disabled)
}

// SetTaskStatus updates the status and updated_at of a task.
func (h *Harness) SetTaskStatus(taskID, status string, updatedAt time.Time) {
	h.t.Helper()
	if updatedAt.IsZero() {
		updatedAt = time.Now().UTC()
	}
	h.Exec(`UPDATE tasks SET status = $2, updated_at = $3 WHERE id = $1`, taskID, status, updatedAt)
}

// CountRows counts rows of a table/view. The name is a trusted test constant.
func (h *Harness) CountRows(qualifiedName string) int {
	h.t.Helper()
	var count int
	if err := h.Pool.QueryRow(context.Background(), "SELECT count(*) FROM "+qualifiedName).Scan(&count); err != nil {
		h.t.Fatalf("observer testkit: count %s: %v", qualifiedName, err)
	}
	return count
}
