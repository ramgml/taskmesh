package httpapi

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
)

// TestSnapshotItemCarriesContentRevision checks the additive outward
// field: a payload materialized after the revision split exposes
// content_revision, a legacy payload without it stays without the key.
func TestSnapshotItemCarriesContentRevision(t *testing.T) {
	taskID := uuid.New()
	projectID := uuid.New()
	updatedAt := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	base := map[string]any{
		"task_id":        taskID.String(),
		"project_id":     projectID.String(),
		"task_title":     "work",
		"status":         "review",
		"revision":       int64(9),
		"updated_at":     updatedAt.Format(time.RFC3339Nano),
		"current_run_id": nil,
		"review_policy":  "required",
		"event_id":       "evt_1",
		"event_key":      "key_1",
		"event_type":     "task.reviewed",
		"project_name":   "proj",
		"created_at":     updatedAt.Format(time.RFC3339Nano),
	}

	withContent := map[string]any{}
	for key, value := range base {
		withContent[key] = value
	}
	withContent["content_revision"] = int64(4)
	payload, err := json.Marshal(withContent)
	if err != nil {
		t.Fatalf("marshal payload: %v", err)
	}
	item, err := snapshotItem(&snapshots.Item{Payload: payload})
	if err != nil {
		t.Fatalf("snapshotItem: %v", err)
	}
	if item.ContentRevision == nil || *item.ContentRevision != 4 {
		t.Fatalf("content_revision = %v, want 4", item.ContentRevision)
	}

	legacy, err := json.Marshal(base)
	if err != nil {
		t.Fatalf("marshal legacy payload: %v", err)
	}
	item, err = snapshotItem(&snapshots.Item{Payload: legacy})
	if err != nil {
		t.Fatalf("snapshotItem legacy: %v", err)
	}
	if item.ContentRevision != nil {
		t.Fatalf("legacy payload content_revision = %v, want absent", *item.ContentRevision)
	}
}
