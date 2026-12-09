// Package events defines the canonical observer event forms.
//
// The package is deliberately free of database access: event_key, result_key
// and event_id are computed in Go (OBSERVER_IMPLEMENTATION_NOTES.md §1) and
// must not depend on PostgreSQL. The canonical forms are frozen for v1.
package events

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/source"
)

// Event types allowed in observer_events.event_type (STORE-003).
const (
	TypeReviewReady = "review_ready"
	TypeFailed      = "failed"
	TypeBlocked     = "blocked"
	TypeCancelled   = "cancelled"
	TypeDone        = "done"
)

// TaskMesh statuses that produce an observer event.
const (
	StatusReview    = "review"
	StatusFailed    = "failed"
	StatusBlocked   = "blocked"
	StatusCancelled = "cancelled"
	StatusDone      = "done"
)

// Namespace is the fixed UUIDv5 namespace of observer event ids (§4).
var Namespace = uuid.MustParse("0b6f6c0e-6f2a-5f63-9b0a-6d1f2c3e4a5b")

// ErrInvalidState marks a task state that cannot be normalized into a
// canonical event (for example a head_commit that is not a full 40-hex SHA).
// A caller may skip such a state and keep processing the rest of the batch.
var ErrInvalidState = errors.New("events: task state has no canonical event")

var headCommitPattern = regexp.MustCompile(`^[0-9a-f]{40}$`)

// TypeForStatus maps a TaskMesh task status to the observer event type
// (EVT-002). The second result is false for statuses that never produce an
// event.
func TypeForStatus(status string) (string, bool) {
	switch status {
	case StatusReview:
		return TypeReviewReady, true
	case StatusFailed:
		return TypeFailed, true
	case StatusBlocked:
		return TypeBlocked, true
	case StatusCancelled:
		return TypeCancelled, true
	case StatusDone:
		return TypeDone, true
	default:
		return "", false
	}
}

// Fingerprint is the state fingerprint of EVT-003.
type Fingerprint struct {
	TaskID          uuid.UUID
	RunID           *uuid.UUID
	Status          string
	HeadCommit      string
	RunTaskRevision *int64
}

// Key returns the canonical event_key (§2):
//
//	<task_id>|<run_id>|<status>|<head_commit>|<run_task_revision>
func (f Fingerprint) Key() (string, error) {
	if f.TaskID == uuid.Nil {
		return "", fmt.Errorf("events: task_id is required")
	}
	if _, ok := TypeForStatus(f.Status); !ok {
		return "", fmt.Errorf("events: status %q does not produce an event", f.Status)
	}
	if f.RunID == nil && f.RunTaskRevision != nil {
		return "", fmt.Errorf("events: run_task_revision requires a run_id")
	}
	if f.RunID != nil && f.RunTaskRevision == nil {
		return "", fmt.Errorf("events: run_id requires a run_task_revision")
	}
	if f.HeadCommit != "" && !headCommitPattern.MatchString(f.HeadCommit) {
		return "", fmt.Errorf("events: head_commit %q is not a full 40-hex SHA", f.HeadCommit)
	}

	var runID, revision string
	if f.RunID != nil {
		runID = f.RunID.String()
		revision = strconv.FormatInt(*f.RunTaskRevision, 10)
	}

	key := strings.Join([]string{
		f.TaskID.String(),
		runID,
		f.Status,
		f.HeadCommit,
		revision,
	}, "|")
	if strings.Count(key, "|") != 4 {
		return "", fmt.Errorf("events: invalid canonical event_key %q", key)
	}
	return key, nil
}

// ID returns the deterministic UUIDv5 of the canonical event_key (EVT-003a).
func (f Fingerprint) ID() (uuid.UUID, error) {
	key, err := f.Key()
	if err != nil {
		return uuid.Nil, err
	}
	return uuid.NewSHA1(Namespace, []byte(key)), nil
}

// ResultKey returns the canonical result_key (§3):
//
//	<task_id>|<run_id>|<run_task_revision>|<head_commit>
func ResultKey(taskID, runID uuid.UUID, runTaskRevision int64, headCommit string) (string, error) {
	if taskID == uuid.Nil || runID == uuid.Nil {
		return "", fmt.Errorf("events: task_id and run_id are required for result_key")
	}
	if runTaskRevision < 0 {
		return "", fmt.Errorf("events: run_task_revision must be non-negative")
	}
	if headCommit != "" && !headCommitPattern.MatchString(headCommit) {
		return "", fmt.Errorf("events: head_commit %q is not a full 40-hex SHA", headCommit)
	}
	return strings.Join([]string{
		taskID.String(),
		runID.String(),
		strconv.FormatInt(runTaskRevision, 10),
		headCommit,
	}, "|"), nil
}

// CanonicalReviewedRun selects the reviewed run by OBS-012c ordering:
// attempt DESC, finished_at DESC NULLS LAST, started_at DESC NULLS LAST,
// id DESC. The caller passes runs already filtered to status = succeeded.
func CanonicalReviewedRun(runs []source.Run) *source.Run {
	var best *source.Run
	for i := range runs {
		run := &runs[i]
		if run.Status != "succeeded" {
			continue
		}
		if best == nil || runPrecedes(*run, *best) {
			best = run
		}
	}
	return best
}

// runPrecedes reports whether a sorts before b in the OBS-012c ordering.
func runPrecedes(a, b source.Run) bool {
	if a.Attempt != b.Attempt {
		return a.Attempt > b.Attempt
	}
	if finished := compareNullableTime(a.FinishedAt, b.FinishedAt); finished != 0 {
		return finished < 0
	}
	if started := compareNullableTime(&a.StartedAt, &b.StartedAt); started != 0 {
		return started < 0
	}
	return a.ID.String() > b.ID.String()
}

// compareNullableTime orders values for the descending OBS-012c sort, where
// NULL sorts last. It returns a negative value when a precedes b.
func compareNullableTime(a, b *time.Time) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return 1
	case b == nil:
		return -1
	case a.Equal(*b):
		return 0
	case a.After(*b):
		return -1
	default:
		return 1
	}
}

// AuditSourceCursor renders a TaskMesh audit cursor as an opaque per-event
// source_cursor (§8): "tm_evt_<bigint>".
func AuditSourceCursor(cursor int64) string {
	return "tm_evt_" + strconv.FormatInt(cursor, 10)
}

// SnapshotSourceCursor renders the deterministic snapshot source_cursor
// (§5): "srcsnap1_" + base64url({"t":..,"u":..}).
func SnapshotSourceCursor(taskID uuid.UUID, updatedAt time.Time) string {
	payload, _ := json.Marshal(struct {
		TaskID    string `json:"t"`
		UpdatedAt string `json:"u"`
	}{
		TaskID:    taskID.String(),
		UpdatedAt: updatedAt.UTC().Format(time.RFC3339Nano),
	})
	return "srcsnap1_" + base64.RawURLEncoding.EncodeToString(payload)
}

// Event is a normalized observer event ready to be written to the outbox.
type Event struct {
	EventID         uuid.UUID
	EventKey        string
	EventType       string
	ProjectID       uuid.UUID
	ProjectName     string
	TaskID          uuid.UUID
	TaskTitle       string
	Status          string
	RunTaskRevision *int64
	RunID           *uuid.UUID
	Attempt         *int32
	SourceCursor    string
	BaseCommit      *string
	HeadCommit      *string
	ResultRef       *string
	Payload         []byte
	TaskUpdatedAt   *time.Time
	CreatedAt       time.Time
}

// Input carries the TaskMesh metadata needed to build one event.
type Input struct {
	Task    source.Task
	Project source.Project
	// Run is the reviewed run for review_ready (OBS-012c) or the provenance
	// run for failed/blocked/cancelled/done (EVT-001b). Nil means the event
	// has no run.
	Run *source.Run
	// Git is the git metadata of Run; nil when the run has none or Run is nil.
	Git          *source.GitResult
	SourceCursor string
	Now          time.Time
}

// Normalize builds one normalized event. The second result is false when the
// task state does not produce an event (for example status still "ready").
func Normalize(in Input) (*Event, bool, error) {
	eventType, ok := TypeForStatus(in.Task.Status)
	if !ok {
		return nil, false, nil
	}
	if in.Task.Status == StatusReview && in.Run == nil {
		// EVT-006: review_ready requires a canonical reviewed run.
		return nil, false, nil
	}

	fp := Fingerprint{
		TaskID: in.Task.ID,
		Status: in.Task.Status,
	}

	var attempt *int32
	if in.Run != nil {
		runID := in.Run.ID
		revision := in.Run.RunTaskRevision
		fp.RunID = &runID
		fp.RunTaskRevision = &revision
		attempt = &in.Run.Attempt
	}
	if in.Git != nil {
		fp.HeadCommit = in.Git.HeadCommit
	}

	key, err := fp.Key()
	if err != nil {
		return nil, false, fmt.Errorf("%w: %v", ErrInvalidState, err)
	}
	eventID, err := fp.ID()
	if err != nil {
		return nil, false, fmt.Errorf("%w: %v", ErrInvalidState, err)
	}

	event := &Event{
		EventID:         eventID,
		EventKey:        key,
		EventType:       eventType,
		ProjectID:       in.Project.ID,
		ProjectName:     in.Project.Name,
		TaskID:          in.Task.ID,
		TaskTitle:       in.Task.Title,
		Status:          in.Task.Status,
		RunTaskRevision: fp.RunTaskRevision,
		RunID:           fp.RunID,
		Attempt:         attempt,
		SourceCursor:    in.SourceCursor,
		CreatedAt:       in.Now.UTC(),
	}

	updated := in.Task.UpdatedAt.UTC()
	event.TaskUpdatedAt = &updated

	if in.Git != nil {
		base := in.Git.BaseCommit
		head := in.Git.HeadCommit
		ref := in.Git.ResultRef
		event.BaseCommit = &base
		event.HeadCommit = &head
		event.ResultRef = &ref
	}

	payload, err := json.Marshal(eventPayload(event))
	if err != nil {
		return nil, false, fmt.Errorf("events: encode payload: %w", err)
	}
	event.Payload = payload
	return event, true, nil
}

// eventPayload keeps the payload to EVT-001 fields only (EVT-009).
func eventPayload(event *Event) map[string]any {
	payload := map[string]any{
		"event_id":          event.EventID.String(),
		"event_key":         event.EventKey,
		"event_type":        event.EventType,
		"project_id":        event.ProjectID.String(),
		"project_name":      event.ProjectName,
		"task_id":           event.TaskID.String(),
		"task_title":        event.TaskTitle,
		"status":            event.Status,
		"run_task_revision": nullableInt(event.RunTaskRevision),
		"run_id":            nullableUUID(event.RunID),
		"attempt":           nullableInt32(event.Attempt),
		"source_cursor":     event.SourceCursor,
		"base_commit":       nullableString(event.BaseCommit),
		"head_commit":       nullableString(event.HeadCommit),
		"result_ref":        nullableString(event.ResultRef),
		"created_at":        event.CreatedAt.UTC().Format(time.RFC3339Nano),
		"task_updated_at":   nullableTime(event.TaskUpdatedAt),
	}
	return payload
}

func nullableInt(value *int64) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableInt32(value *int32) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableUUID(value *uuid.UUID) any {
	if value == nil {
		return nil
	}
	return value.String()
}

func nullableString(value *string) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullableTime(value *time.Time) any {
	if value == nil {
		return nil
	}
	return value.UTC().Format(time.RFC3339Nano)
}
