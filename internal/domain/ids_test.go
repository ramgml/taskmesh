package domain_test

import (
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
)

func TestParseTaskIDAcceptsUUID(t *testing.T) {
	id, err := domain.ParseTaskID("11111111-2222-3333-4444-555555555555")
	if err != nil {
		t.Fatalf("ParseTaskID: %v", err)
	}
	if id.String() != "11111111-2222-3333-4444-555555555555" {
		t.Fatalf("id = %q", id)
	}
}

func TestParseTaskIDRejectsGarbage(t *testing.T) {
	for _, in := range []string{"", "   ", "not-a-uuid"} {
		if _, err := domain.ParseTaskID(in); err == nil {
			t.Fatalf("ParseTaskID(%q) must fail", in)
		} else if domain.CodeOf(err) != domain.CodeInvalidState {
			t.Fatalf("ParseTaskID(%q) code = %q", in, domain.CodeOf(err))
		}
	}
}

func TestNewIDsAreUnique(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 100; i++ {
		id := domain.NewTaskID().String()
		if seen[id] {
			t.Fatalf("duplicate task id %q", id)
		}
		seen[id] = true
	}
}

func TestParseRequestKeyRejectsEmpty(t *testing.T) {
	if _, err := domain.ParseRequestKey("  "); err == nil {
		t.Fatal("empty request key must be rejected")
	}
	key, err := domain.ParseRequestKey(" key-1 ")
	if err != nil {
		t.Fatalf("ParseRequestKey: %v", err)
	}
	if key.String() != "key-1" {
		t.Fatalf("key = %q", key)
	}
}
