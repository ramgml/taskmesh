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
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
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
//
// The event identity is never empty: a row whose state has no materialized
// observer event yet still receives the canonical event_key/event_id derived
// by events.Normalize, so it is identical to the event reconcile creates later
// (EVT-003/EVT-003a). A row whose state has no canonical event at all is
// omitted from the response.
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

	if h.opts.Snapshots == nil || h.opts.SnapshotEvents == nil {
		internalError(w)
		return
	}

	var (
		version          int64
		versionCreatedAt time.Time
		after            *snapshots.Position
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
		// Check returns the version creation time used as the stable
		// created_at of derived snapshot rows.
		checked, err := h.opts.Snapshots.Check(r.Context(), consumer.ID, cursor.Version, filterKey)
		if err != nil {
			writeSnapshotError(w, err)
			return
		}
		version = checked.SnapshotVersion
		versionCreatedAt = checked.CreatedAt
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
		versionCreatedAt = created.CreatedAt
	}

	enricher := h.opts.SnapshotEvents.NewSnapshotEnricher()
	tasks, next, err := h.collectSnapshotTasks(r, consumer, enricher, version, versionCreatedAt,
		filterKey, after, limit)
	if err != nil {
		writeSnapshotError(w, err)
		return
	}

	response := taskSnapshot{SnapshotVersion: version, Tasks: tasks}
	if next != nil {
		cursor := encodeSnapshotCursor(snapshotCursor{
			Version:    version,
			ConsumerID: consumer.ID,
			UpdatedAt:  next.UpdatedAt,
			TaskID:     next.TaskID,
			FilterKey:  filterKey,
		})
		response.NextSnapshotCursor = &cursor
	}
	writeJSON(w, http.StatusOK, response)
}

// collectSnapshotTasks reads the version in batches until it has limit
// returned rows or the version ends. Rows without a canonical event are
// skipped, so the loop keeps fetching instead of returning a short page. The
// next position is the last returned row; nil means the version ended.
func (h *handler) collectSnapshotTasks(r *http.Request, consumer auth.Consumer,
	enricher SnapshotEnricher, version int64, versionCreatedAt time.Time,
	filterKey string, after *snapshots.Position, limit int) ([]taskSnapshotItem, *snapshots.Position, error) {

	collected := make([]taskSnapshotItem, 0, limit)
	position := after
	var lastReturned *snapshots.Position

	for {
		fetch := limit - len(collected) + 1
		if fetch > snapshots.MaximumLimit {
			fetch = snapshots.MaximumLimit
		}
		if fetch < 1 {
			fetch = 1
		}

		items, _, err := h.opts.Snapshots.Page(
			r.Context(), consumer.ID, version, filterKey, position, fetch)
		if err != nil {
			return nil, nil, err
		}

		more := false
		for i := range items {
			item, ok, err := h.snapshotItem(r, enricher, &items[i], versionCreatedAt)
			if err != nil {
				return nil, nil, err
			}
			if !ok {
				continue
			}
			if len(collected) == limit {
				more = true
				break
			}
			collected = append(collected, item)
			last := snapshots.Position{UpdatedAt: items[i].UpdatedAt, TaskID: items[i].TaskID}
			lastReturned = &last
		}

		if more {
			return collected, lastReturned, nil
		}
		if len(items) < fetch {
			// The version ended.
			return collected, nil, nil
		}
		last := items[len(items)-1]
		position = &snapshots.Position{UpdatedAt: last.UpdatedAt, TaskID: last.TaskID}
	}
}

// snapshotItem enriches one materialized row with its canonical EVT-001
// metadata. The second result is false when the state has no canonical event
// and the row must be omitted.
func (h *handler) snapshotItem(r *http.Request, enricher SnapshotEnricher,
	item *snapshots.Item, versionCreatedAt time.Time) (taskSnapshotItem, bool, error) {

	var payload snapshotPayload
	if err := json.Unmarshal(item.Payload, &payload); err != nil {
		return taskSnapshotItem{}, false, err
	}
	taskID, err := uuid.Parse(payload.TaskID)
	if err != nil {
		return taskSnapshotItem{}, false, err
	}
	projectID, err := uuid.Parse(payload.ProjectID)
	if err != nil {
		return taskSnapshotItem{}, false, err
	}
	updatedAt, err := time.Parse(time.RFC3339Nano, payload.UpdatedAt)
	if err != nil {
		return taskSnapshotItem{}, false, err
	}

	metadata, err := enricher.Metadata(r.Context(), obspostgres.SnapshotRow{
		TaskID:    taskID,
		ProjectID: projectID,
		TaskTitle: payload.TaskTitle,
		Status:    payload.Status,
		Revision:  payload.Revision,
		UpdatedAt: updatedAt.UTC(),
	}, versionCreatedAt)
	if err != nil {
		return taskSnapshotItem{}, false, err
	}
	if metadata == nil {
		return taskSnapshotItem{}, false, nil
	}

	result := taskSnapshotItem{
		EventID:         metadata.EventID.String(),
		EventKey:        metadata.EventKey,
		EventType:       metadata.EventType,
		ProjectID:       projectID.String(),
		ProjectName:     metadata.ProjectName,
		TaskID:          taskID.String(),
		TaskTitle:       payload.TaskTitle,
		Status:          payload.Status,
		RunTaskRevision: metadata.RunTaskRevision,
		Attempt:         metadata.Attempt,
		SourceCursor:    metadata.SourceCursor,
		BaseCommit:      metadata.BaseCommit,
		HeadCommit:      metadata.HeadCommit,
		ResultRef:       metadata.ResultRef,
		CreatedAt:       metadata.CreatedAt.UTC().Format(time.RFC3339Nano),
		TaskUpdatedAt:   ptrString(updatedAt.UTC().Format(time.RFC3339Nano)),
	}
	if metadata.RunID != nil {
		result.RunID = ptrString(metadata.RunID.String())
	}
	if metadata.ReviewedRunID != nil {
		result.ReviewedRunID = ptrString(metadata.ReviewedRunID.String())
	}
	return result, true, nil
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
