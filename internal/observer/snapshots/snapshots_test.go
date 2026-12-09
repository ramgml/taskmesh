package snapshots

import (
	"testing"

	"github.com/google/uuid"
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
