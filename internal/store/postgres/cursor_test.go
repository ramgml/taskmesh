package postgres

import (
	"testing"
	"time"
)

func TestCursorRoundTrip(t *testing.T) {
	created := time.Date(2024, 5, 17, 10, 30, 0, 123456789, time.UTC)
	cursor := Cursor{CreatedAt: created, ID: "3f7c1c66-0000-4000-8000-000000000001"}

	encoded := cursor.String()
	if encoded == "" {
		t.Fatal("cursor must not be empty")
	}

	decoded, err := ParseCursor(encoded)
	if err != nil {
		t.Fatalf("ParseCursor: %v", err)
	}
	if !decoded.CreatedAt.Equal(created) {
		t.Fatalf("created at = %v, want %v", decoded.CreatedAt, created)
	}
	if decoded.ID != cursor.ID {
		t.Fatalf("id = %q, want %q", decoded.ID, cursor.ID)
	}
}

func TestParseCursorRejectsGarbage(t *testing.T) {
	cases := []string{
		"",
		"   ",
		"not-base64!!",
		"bm90LWEtY3Vyc29y",
	}
	for _, value := range cases {
		if _, err := ParseCursor(value); err == nil {
			t.Fatalf("ParseCursor(%q) must fail", value)
		}
	}
}

func TestEventCursorRoundTrip(t *testing.T) {
	cursor := EventCursor(42)
	if cursor.String() != "42" {
		t.Fatalf("string = %q", cursor.String())
	}

	parsed, err := ParseEventCursor("42")
	if err != nil {
		t.Fatalf("ParseEventCursor: %v", err)
	}
	if parsed != cursor {
		t.Fatalf("cursor = %d", parsed)
	}
}

func TestParseEventCursorRejectsGarbage(t *testing.T) {
	for _, value := range []string{"", "  ", "abc", "1.5"} {
		if _, err := ParseEventCursor(value); err == nil {
			t.Fatalf("ParseEventCursor(%q) must fail", value)
		}
	}
}
