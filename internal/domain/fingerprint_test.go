package domain_test

import (
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
)

func TestFingerprintIsKeyOrderIndependent(t *testing.T) {
	target := domain.FingerprintTarget{TaskID: "task-1"}

	first, err := domain.NewRequestFingerprint("task.create", "POST /v1/tasks", target, map[string]any{
		"title": "x", "priority": 1,
	})
	if err != nil {
		t.Fatalf("NewRequestFingerprint: %v", err)
	}
	second, err := domain.NewRequestFingerprint("task.create", "POST /v1/tasks", target, map[string]any{
		"priority": 1, "title": "x",
	})
	if err != nil {
		t.Fatalf("NewRequestFingerprint: %v", err)
	}
	if !first.Equal(second) {
		t.Fatalf("fingerprints must match:\n%s\n%s", first.String(), second.String())
	}
	if first.Hash() != second.Hash() {
		t.Fatal("hashes must match")
	}
}

func TestFingerprintDiffersByTarget(t *testing.T) {
	payload := map[string]any{"title": "x"}

	first, _ := domain.NewRequestFingerprint("task.complete", "POST /v1/runs/{id}/complete",
		domain.FingerprintTarget{TaskID: "task-1", RunID: "run-1"}, payload)
	second, _ := domain.NewRequestFingerprint("task.complete", "POST /v1/runs/{id}/complete",
		domain.FingerprintTarget{TaskID: "task-2", RunID: "run-1"}, payload)

	if first.Equal(second) {
		t.Fatal("different targets must produce different fingerprints")
	}
}

func TestFingerprintDiffersByOperationAndEndpoint(t *testing.T) {
	target := domain.FingerprintTarget{TaskID: "task-1"}
	payload := map[string]any{"a": 1}

	base, _ := domain.NewRequestFingerprint("task.create", "POST /v1/tasks", target, payload)
	otherOp, _ := domain.NewRequestFingerprint("task.update", "POST /v1/tasks", target, payload)
	otherEndpoint, _ := domain.NewRequestFingerprint("task.create", "task_create", target, payload)

	if base.Equal(otherOp) {
		t.Error("operation must affect the fingerprint")
	}
	if base.Equal(otherEndpoint) {
		t.Error("endpoint must affect the fingerprint")
	}
}

func TestFingerprintDiffersByPayload(t *testing.T) {
	target := domain.FingerprintTarget{TaskID: "task-1"}

	first, _ := domain.NewRequestFingerprint("task.create", "POST /v1/tasks", target, map[string]any{"title": "a"})
	second, _ := domain.NewRequestFingerprint("task.create", "POST /v1/tasks", target, map[string]any{"title": "b"})

	if first.Equal(second) {
		t.Fatal("different payloads must produce different fingerprints")
	}
}

func TestFingerprintNilPayload(t *testing.T) {
	fp, err := domain.NewRequestFingerprint("event.list", "GET /v1/events", domain.FingerprintTarget{}, nil)
	if err != nil {
		t.Fatalf("NewRequestFingerprint: %v", err)
	}
	if fp.Payload != "" {
		t.Fatalf("payload = %q, want empty", fp.Payload)
	}
}
