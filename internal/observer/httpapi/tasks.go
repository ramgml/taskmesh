package httpapi

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/events"
	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
)

// SnapshotTail checks whether the materialized version has any row after the
// position. It is only needed for the maximum page size, where the extra-row
// trick of the page query is unavailable.
type SnapshotTail interface {
	SnapshotHasMore(ctx context.Context, version int64, updatedAt time.Time,
		taskID uuid.UUID) (bool, error)
}

// The snapshot status filter is the API-012 allowlist. It is narrower than
// the TaskMesh status vocabulary: only statuses that produce an observer
// event are actionable.
var snapshotStatuses = map[string]bool{
	"review": true, "failed": true, "blocked": true, "cancelled": true, "done": true,
}

var snapshotQueryParams = map[string]bool{
	"status": true, "project_id": true, "limit": true, "snapshot_cursor": true,
}

// snapshotPayload is the materialized row of one task (STORE-021).
type snapshotPayload struct {
	TaskID       string  `json:"task_id"`
	ProjectID    string  `json:"project_id"`
	TaskTitle    string  `json:"task_title"`
	Status       string  `json:"status"`
	Revision     int64   `json:"revision"`
	UpdatedAt    string  `json:"updated_at"`
	CurrentRunID *string `json:"current_run_id"`
	ReviewPolicy string  `json:"review_policy"`
}

// taskSnapshotItem is one TaskSnapshotItem of the OpenAPI contract.
type taskSnapshotItem struct {
	EventID         string  `json:"event_id"`
	EventCursor     string  `json:"event_cursor,omitempty"`
	EventKey        string  `json:"event_key"`
	EventType       string  `json:"event_type"`
	ProjectID       string  `json:"project_id"`
	ProjectName     string  `json:"project_name"`
	TaskID          string  `json:"task_id"`
	TaskTitle       string  `json:"task_title"`
	Status          string  `json:"status"`
	RunTaskRevision *int64  `json:"run_task_revision"`
	RunID           *string `json:"run_id"`
	ReviewedRunID   *string `json:"reviewed_run_id"`
	Attempt         *int32  `json:"attempt"`
	SourceCursor    string  `json:"source_cursor,omitempty"`
	BaseCommit      *string `json:"base_commit"`
	HeadCommit      *string `json:"head_commit"`
	ResultRef       *string `json:"result_ref"`
	CreatedAt       string  `json:"created_at"`
	TaskUpdatedAt   *string `json:"task_updated_at"`
}

// taskSnapshot is the GET /tasks response.
type taskSnapshot struct {
	SnapshotVersion    int64              `json:"snapshot_version"`
	NextSnapshotCursor *string            `json:"next_snapshot_cursor"`
	Tasks              []taskSnapshotItem `json:"tasks"`
}

func (h *handler) tasks(w http.ResponseWriter, r *http.Request, consumer auth.Consumer) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	values := r.URL.Query()
	if details, ok := checkQuery(values, snapshotQueryParams); !ok {
		invalidRequest(w, "the query contains an unknown or duplicated parameter", details)
		return
	}

	statuses, err := parseSnapshotStatuses(values)
	if err != nil {
		invalidRequest(w, err.Error(), nil)
		return
	}
	projectID, err := parseProjectID(values, "project_id")
	if err != nil {
		invalidRequest(w, err.Error(), nil)
		return
	}
	if projectID != nil && !consumer.HasProject(*projectID) {
		writeError(w, codeForbidden, "the project is not in the consumer allowlist", nil)
		return
	}
	limit, err := parseLimit(values)
	if err != nil {
		invalidRequest(w, err.Error(), nil)
		return
	}

	filter := snapshots.Filter{ProjectID: projectID, Statuses: statuses, Limit: limit}
	filterKey, err := filter.Key()
	if err != nil {
		invalidRequest(w, "the snapshot filter is invalid", nil)
		return
	}

	var (
		version   int64
		after     *snapshots.Position
		cursorRaw = values.Get("snapshot_cursor")
	)
	if cursorRaw != "" {
		cursor, err := decodeSnapshotCursor(cursorRaw)
		if err != nil {
			invalidRequest(w, "the snapshot_cursor is invalid", nil)
			return
		}
		if cursor.ConsumerID != consumer.ID || cursor.FilterKey != filterKey {
			invalidRequest(w, "the snapshot_cursor does not belong to this consumer and filter", nil)
			return
		}
		version = cursor.Version
		after = &snapshots.Position{UpdatedAt: cursor.UpdatedAt, TaskID: cursor.TaskID}
	} else {
		if h.opts.Snapshots == nil {
			internalError(w)
			return
		}
		created, err := h.opts.Snapshots.Create(r.Context(), consumer.ID, filter)
		if err != nil {
			if errors.Is(err, snapshots.ErrFilterForbidden) {
				writeError(w, codeForbidden, "the project is not in the consumer allowlist", nil)
				return
			}
			internalError(w)
			return
		}
		version = created.SnapshotVersion
	}

	if h.opts.Snapshots == nil {
		internalError(w)
		return
	}
	// One extra row detects whether another page exists.
	fetch := limit + 1
	if fetch > snapshots.MaximumLimit {
		fetch = snapshots.MaximumLimit
	}
	items, _, err := h.opts.Snapshots.Page(r.Context(), consumer.ID, version, filterKey, after, fetch)
	if err != nil {
		switch {
		case errors.Is(err, snapshots.ErrVersionNotFound),
			errors.Is(err, snapshots.ErrVersionForbidden),
			errors.Is(err, snapshots.ErrFilterMismatch),
			errors.Is(err, snapshots.ErrVersionExpired),
			errors.Is(err, snapshots.ErrConsumerNotFound):
			invalidRequest(w, "the snapshot version is not accessible", nil)
		default:
			internalError(w)
		}
		return
	}

	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}
	if !hasMore && len(items) == snapshots.MaximumLimit {
		// The extra-row trick is unavailable at the maximum page size.
		last := items[len(items)-1]
		if h.opts.SnapshotTail != nil {
			more, err := h.opts.SnapshotTail.SnapshotHasMore(
				r.Context(), version, last.UpdatedAt, last.TaskID)
			if err != nil {
				internalError(w)
				return
			}
			hasMore = more
		}
	}

	response := taskSnapshot{
		SnapshotVersion: version,
		Tasks:           make([]taskSnapshotItem, 0, len(items)),
	}
	for i := range items {
		item, actionable, err := h.snapshotItem(r, consumer, &items[i])
		if err != nil {
			internalError(w)
			return
		}
		if !actionable {
			continue
		}
		response.Tasks = append(response.Tasks, item)
	}
	if hasMore {
		last := items[len(items)-1]
		next := encodeSnapshotCursor(snapshotCursor{
			Version:    version,
			ConsumerID: consumer.ID,
			UpdatedAt:  last.UpdatedAt,
			TaskID:     last.TaskID,
			FilterKey:  filterKey,
		})
		response.NextSnapshotCursor = &next
	}
	writeJSON(w, http.StatusOK, response)
}

// snapshotItem enriches one materialized row with observer event metadata and
// reports whether the row is actionable (has an event-producing status).
func (h *handler) snapshotItem(r *http.Request, _ auth.Consumer,
	item *snapshots.Item) (taskSnapshotItem, bool, error) {

	var payload snapshotPayload
	if err := json.Unmarshal(item.Payload, &payload); err != nil {
		return taskSnapshotItem{}, false, err
	}
	if !snapshotStatuses[payload.Status] {
		return taskSnapshotItem{}, false, nil
	}
	eventType, ok := events.TypeForStatus(payload.Status)
	if !ok {
		return taskSnapshotItem{}, false, nil
	}

	result := taskSnapshotItem{
		ProjectID:   payload.ProjectID,
		TaskID:      payload.TaskID,
		TaskTitle:   payload.TaskTitle,
		Status:      payload.Status,
		EventType:   eventType,
		CreatedAt:   payload.UpdatedAt,
		HeadCommit:  nil,
		BaseCommit:  nil,
		ResultRef:   nil,
		ProjectName: "",
	}

	event, err := h.opts.Deliveries.LatestTaskEvent(r.Context(), item.TaskID, payload.Status)
	if err != nil {
		return taskSnapshotItem{}, false, err
	}
	if event == nil {
		// No materialized event yet: fall back to the deterministic identity
		// of the task state. updated_at does not take part in the event key.
		fingerprint := events.Fingerprint{TaskID: item.TaskID, Status: payload.Status}
		eventKey, err := fingerprint.Key()
		if err != nil {
			return taskSnapshotItem{}, false, err
		}
		eventID, err := fingerprint.ID()
		if err != nil {
			return taskSnapshotItem{}, false, err
		}
		result.EventID = eventID.String()
		result.EventKey = eventKey
		result.TaskUpdatedAt = ptrString(payload.UpdatedAt)
		return result, true, nil
	}

	result.EventID = event.EventID.String()
	result.EventCursor = encodeEventCursor(event.EventCursor)
	result.EventKey = event.EventKey
	result.EventType = event.EventType
	result.ProjectID = event.ProjectID.String()
	result.ProjectName = event.ProjectName
	result.TaskID = event.TaskID.String()
	result.TaskTitle = event.TaskTitle
	result.Status = event.Status
	result.RunTaskRevision = event.RunTaskRevision
	result.Attempt = event.Attempt
	result.SourceCursor = event.SourceCursor
	result.BaseCommit = event.BaseCommit
	result.HeadCommit = event.HeadCommit
	result.ResultRef = event.ResultRef
	result.CreatedAt = event.CreatedAt.UTC().Format(time.RFC3339Nano)
	if event.TaskUpdatedAt != nil {
		result.TaskUpdatedAt = ptrString(event.TaskUpdatedAt.UTC().Format(time.RFC3339Nano))
	} else {
		result.TaskUpdatedAt = ptrString(payload.UpdatedAt)
	}
	if event.RunID != nil {
		result.RunID = ptrString(event.RunID.String())
		if event.EventType == events.TypeReviewReady {
			result.ReviewedRunID = ptrString(event.RunID.String())
		}
	}
	return result, true, nil
}

// parseSnapshotStatuses parses the comma-separated status filter.
func parseSnapshotStatuses(values url.Values) ([]string, error) {
	raw := values.Get("status")
	if raw == "" {
		return nil, nil
	}
	seen := make(map[string]bool)
	statuses := make([]string, 0)
	for _, part := range splitCSV(raw) {
		if part == "" {
			continue
		}
		if !snapshotStatuses[part] {
			return nil, errors.New("status contains an unsupported value")
		}
		if seen[part] {
			continue
		}
		seen[part] = true
		statuses = append(statuses, part)
	}
	return statuses, nil
}

func splitCSV(raw string) []string {
	var parts []string
	start := 0
	for i := 0; i <= len(raw); i++ {
		if i == len(raw) || raw[i] == ',' {
			parts = append(parts, raw[start:i])
			start = i + 1
		}
	}
	return parts
}

func ptrString(value string) *string { return &value }
