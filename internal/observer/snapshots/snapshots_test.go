package snapshots

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/source"
)

func TestFilterKeyCanonical(t *testing.T) {
	project := uuid.MustParse("11111111-1111-4111-8111-111111111111")

	base := Filter{ProjectID: &project, Statuses: []string{"review", "failed"}, Limit: 50}
	reordered := Filter{ProjectID: &project, Statuses: []string{"failed", "review", "failed"}, Limit: 50}
	otherLimit := Filter{ProjectID: &project, Statuses: []string{"failed", "review"}, Limit: 10}
	otherProject := Filter{Statuses: []string{"failed", "review"}, Limit: 50}

	baseKey, err := base.Key()
	if err != nil {
		t.Fatalf("Key(): %v", err)
	}
	if len(baseKey) != 64 {
		t.Fatalf("filter key length = %d, want 64", len(baseKey))
	}
	reorderedKey, err := reordered.Key()
	if err != nil {
		t.Fatalf("Key(): %v", err)
	}
	if reorderedKey != baseKey {
		t.Fatalf("status order changed the filter key: %q != %q", reorderedKey, baseKey)
	}
	if key, _ := otherLimit.Key(); key == baseKey {
		t.Fatal("limit must be part of the filter binding")
	}
	if key, _ := otherProject.Key(); key == baseKey {
		t.Fatal("project must be part of the filter binding")
	}
}

func TestFilterNormalizeRejectsUnknownStatus(t *testing.T) {
	if _, err := (Filter{Statuses: []string{"invented"}}).Key(); err == nil {
		t.Fatal("unknown status was accepted")
	}
}

func TestFilterNormalizeRejectsExcessLimit(t *testing.T) {
	if _, err := (Filter{Limit: MaximumLimit + 1}).Key(); err == nil {
		t.Fatalf("limit above %d was accepted instead of failing validation", MaximumLimit)
	}
	if normalized, err := (Filter{Limit: 0}).Normalize(); err != nil || normalized.Limit != DefaultLimit {
		t.Fatalf("empty limit = %d, %v; want the default %d", normalized.Limit, err, DefaultLimit)
	}
}

func TestSnapshotItemPayloadCarriesContentRevision(t *testing.T) {
	task := &source.Task{
		ID:              uuid.MustParse("22222222-2222-4222-8222-222222222222"),
		ProjectID:       uuid.MustParse("11111111-1111-4111-8111-111111111111"),
		Title:           "work",
		Status:          "review",
		Revision:        9,
		ContentRevision: 4,
		UpdatedAt:       time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
		ReviewPolicy:    "required",
	}
	item, err := snapshotItem(1, task, nil)
	if err != nil {
		t.Fatalf("snapshotItem: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(item.Payload, &payload); err != nil {
		t.Fatalf("unmarshal payload: %v", err)
	}
	if payload["revision"] != float64(9) {
		t.Fatalf("payload revision = %v, want lifecycle 9", payload["revision"])
	}
	if payload["content_revision"] != float64(4) {
		t.Fatalf("payload content_revision = %v, want 4", payload["content_revision"])
	}
}
