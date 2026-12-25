package httpapi

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
)

// The snapshot status filter is the TaskStatus enum of the OpenAPI contract
// and the API-012 allowlist. It is narrower than the TaskMesh status
// vocabulary: pending/ready/running never appear in a snapshot response, so
// "any status" is not a valid snapshot filter.
var snapshotStatuses = map[string]bool{
	"review": true, "failed": true, "blocked": true, "cancelled": true, "done": true,
}

// defaultSnapshotStatuses is the explicit default filter. The filter_key of a
// request without status therefore binds these five statuses, not "*": a
// version materialized over every TaskMesh status could not be served without
// violating the TaskStatus enum.
var defaultSnapshotStatuses = []string{"review", "failed", "blocked", "cancelled", "done"}

var snapshotQueryParams = map[string]bool{
	"status": true, "project_id": true, "limit": true, "snapshot_cursor": true,
}

// snapshotPayload is the materialized row of one task (STORE-021). The
// canonical EVT-001 metadata is materialized with the version, so a page never
// reads live sources and every page of one version returns the same values.
type snapshotPayload struct {
	TaskID          string  `json:"task_id"`
	ProjectID       string  `json:"project_id"`
	TaskTitle       string  `json:"task_title"`
	Status          string  `json:"status"`
	Revision        int64   `json:"revision"`
	ContentRevision int64   `json:"content_revision"`
	UpdatedAt       string  `json:"updated_at"`
	CurrentRunID    *string `json:"current_run_id"`
	ReviewPolicy    string  `json:"review_policy"`

	EventID         string  `json:"event_id"`
	EventCursor     *int64  `json:"event_cursor"`
	EventKey        string  `json:"event_key"`
	EventType       string  `json:"event_type"`
	ProjectName     string  `json:"project_name"`
	RunTaskRevision *int64  `json:"run_task_revision"`
	RunID           *string `json:"run_id"`
	ReviewedRunID   *string `json:"reviewed_run_id"`
	Attempt         *int32  `json:"attempt"`
	SourceCursor    string  `json:"source_cursor"`
	BaseCommit      *string `json:"base_commit"`
	HeadCommit      *string `json:"head_commit"`
	ResultRef       *string `json:"result_ref"`
	CreatedAt       string  `json:"created_at"`
	TaskUpdatedAt   *string `json:"task_updated_at"`
}

// taskSnapshotItem is one TaskSnapshotItem of the OpenAPI contract.
type taskSnapshotItem struct {
	EventID     string `json:"event_id"`
	EventCursor string `json:"event_cursor,omitempty"`
	EventKey    string `json:"event_key"`
	EventType   string `json:"event_type"`
	ProjectID   string `json:"project_id"`
	ProjectName string `json:"project_name"`
	TaskID      string `json:"task_id"`
	TaskTitle   string `json:"task_title"`
	Status      string `json:"status"`
	// ContentRevision is the task content identity at snapshot time
	// (additive; absent in payloads materialized before the split).
	ContentRevision *int64  `json:"content_revision,omitempty"`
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
	if h.opts.Snapshots == nil {
		internalError(w)
		return
	}

	var (
		version int64
		after   *snapshots.Position
	)
	if raw := values.Get("snapshot_cursor"); raw != "" {
		cursor, err := decodeSnapshotCursor(raw)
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

	// One extra row detects whether another page exists. The version contains
	// only rows that received canonical metadata at creation time, so limit
	// and next_snapshot_cursor count materialized rows directly.
	fetch := limit + 1
	if fetch > snapshots.MaximumLimit {
		fetch = snapshots.MaximumLimit
	}
	items, _, err := h.opts.Snapshots.Page(r.Context(), consumer.ID, version, filterKey, after, fetch)
	if err != nil {
		writeSnapshotError(w, err)
		return
	}

	hasMore := len(items) > limit
	if hasMore {
		items = items[:limit]
	}
	if !hasMore && len(items) == snapshots.MaximumLimit {
		// The extra-row trick is unavailable at the maximum page size: probe
		// one row after the last returned position.
		last := items[len(items)-1]
		probe, _, err := h.opts.Snapshots.Page(r.Context(), consumer.ID, version, filterKey,
			&snapshots.Position{UpdatedAt: last.UpdatedAt, TaskID: last.TaskID}, 1)
		if err != nil {
			writeSnapshotError(w, err)
			return
		}
		hasMore = len(probe) > 0
	}

	response := taskSnapshot{
		SnapshotVersion: version,
		Tasks:           make([]taskSnapshotItem, 0, len(items)),
	}
	for i := range items {
		item, err := snapshotItem(&items[i])
		if err != nil {
			internalError(w)
			return
		}
		response.Tasks = append(response.Tasks, item)
	}
	if hasMore {
		last := items[len(items)-1]
		cursor := encodeSnapshotCursor(snapshotCursor{
			Version:    version,
			ConsumerID: consumer.ID,
			UpdatedAt:  last.UpdatedAt,
			TaskID:     last.TaskID,
			FilterKey:  filterKey,
		})
		response.NextSnapshotCursor = &cursor
	}
	writeJSON(w, http.StatusOK, response)
}

// snapshotItem maps one materialized row to TaskSnapshotItem. It reads only
// the version payload.
func snapshotItem(item *snapshots.Item) (taskSnapshotItem, error) {
	var payload snapshotPayload
	if err := json.Unmarshal(item.Payload, &payload); err != nil {
		return taskSnapshotItem{}, err
	}
	taskID, err := uuid.Parse(payload.TaskID)
	if err != nil {
		return taskSnapshotItem{}, err
	}
	projectID, err := uuid.Parse(payload.ProjectID)
	if err != nil {
		return taskSnapshotItem{}, err
	}
	if _, err := time.Parse(time.RFC3339Nano, payload.UpdatedAt); err != nil {
		return taskSnapshotItem{}, err
	}
	result := taskSnapshotItem{
		EventID:         payload.EventID,
		EventKey:        payload.EventKey,
		EventType:       payload.EventType,
		ProjectID:       projectID.String(),
		ProjectName:     payload.ProjectName,
		TaskID:          taskID.String(),
		TaskTitle:       payload.TaskTitle,
		Status:          payload.Status,
		RunTaskRevision: payload.RunTaskRevision,
		RunID:           payload.RunID,
		ReviewedRunID:   payload.ReviewedRunID,
		Attempt:         payload.Attempt,
		SourceCursor:    payload.SourceCursor,
		BaseCommit:      payload.BaseCommit,
		HeadCommit:      payload.HeadCommit,
		ResultRef:       payload.ResultRef,
		CreatedAt:       payload.CreatedAt,
		TaskUpdatedAt:   payload.TaskUpdatedAt,
	}
	if payload.ContentRevision > 0 {
		contentRevision := payload.ContentRevision
		result.ContentRevision = &contentRevision
	}
	if payload.EventCursor != nil {
		result.EventCursor = encodeEventCursor(*payload.EventCursor)
	}
	return result, nil
}

// writeSnapshotError maps a snapshot store error: version and binding problems
// are invalid_request, everything else stays a redacted transport error.
func writeSnapshotError(w http.ResponseWriter, err error) {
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
}

// parseSnapshotStatuses parses the comma-separated status filter. Without a
// filter the five TaskStatus values are bound explicitly, so the filter_key
// never encodes "any TaskMesh status".
func parseSnapshotStatuses(values url.Values) ([]string, error) {
	raw := values.Get("status")
	if raw == "" {
		return append([]string(nil), defaultSnapshotStatuses...), nil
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
	if len(statuses) == 0 {
		return nil, errors.New("status must contain at least one value")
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
