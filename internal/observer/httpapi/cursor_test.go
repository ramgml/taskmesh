package httpapi

import (
	"encoding/base64"
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestSequenceCursorRoundTrip(t *testing.T) {
	if got := decodeMustEvent(t, encodeEventCursor(42)); got != 42 {
		t.Fatalf("event seq = %d, want 42", got)
	}
	if got := decodeMustDelivery(t, encodeDeliveryCursor(0)); got != 0 {
		t.Fatalf("delivery seq = %d, want 0", got)
	}
	if got := encodeEventCursor(7); got[:len(eventCursorPrefix)] != eventCursorPrefix {
		t.Fatalf("event cursor %q has no %s prefix", got, eventCursorPrefix)
	}
	if got := encodeDeliveryCursor(7); got[:len(deliveryCursorPrefix)] != deliveryCursorPrefix {
		t.Fatalf("delivery cursor %q has no %s prefix", got, deliveryCursorPrefix)
	}
}

func TestCursorTypeSwapIsRejected(t *testing.T) {
	delivery := encodeDeliveryCursor(3)
	if _, err := decodeEventCursor(delivery); !errors.Is(err, errCursorMalformed) {
		t.Fatalf("event decode of a delivery cursor = %v", err)
	}
	event := encodeEventCursor(3)
	if _, err := decodeDeliveryCursor(event); !errors.Is(err, errCursorMalformed) {
		t.Fatalf("delivery decode of an event cursor = %v", err)
	}
	if _, err := decodeEventCursor(encodeSnapshotCursor(testSnapshotCursor())); !errors.Is(err, errCursorMalformed) {
		t.Fatalf("event decode of a snapshot cursor = %v", err)
	}
}

func TestCursorBrokenBase64IsRejected(t *testing.T) {
	if _, err := decodeDeliveryCursor(deliveryCursorPrefix + "!!!!"); !errors.Is(err, errCursorMalformed) {
		t.Fatalf("broken base64 = %v", err)
	}
	if _, err := decodeDeliveryCursor(deliveryCursorPrefix); !errors.Is(err, errCursorMalformed) {
		t.Fatalf("empty payload = %v", err)
	}
}

func TestCursorInvalidJSONIsRejected(t *testing.T) {
	cases := []string{
		`{"seq":"x"}`,
		`{"seq":1,"extra":true}`,
		`{"seq":1} trailing`,
		`not-json`,
	}
	for _, payload := range cases {
		value := deliveryCursorPrefix + base64.RawURLEncoding.EncodeToString([]byte(payload))
		if _, err := decodeDeliveryCursor(value); !errors.Is(err, errCursorMalformed) {
			t.Errorf("payload %q = %v", payload, err)
		}
	}
}

func TestNegativeSequenceIsRejected(t *testing.T) {
	value := deliveryCursorPrefix +
		base64.RawURLEncoding.EncodeToString([]byte(`{"seq":-1}`))
	if _, err := decodeDeliveryCursor(value); !errors.Is(err, errCursorMalformed) {
		t.Fatalf("negative seq = %v", err)
	}
}

func TestSnapshotCursorRoundTrip(t *testing.T) {
	want := testSnapshotCursor()
	decoded, err := decodeSnapshotCursor(encodeSnapshotCursor(want))
	if err != nil {
		t.Fatalf("decodeSnapshotCursor(): %v", err)
	}
	if decoded.Version != want.Version || decoded.ConsumerID != want.ConsumerID ||
		!decoded.UpdatedAt.Equal(want.UpdatedAt) || decoded.TaskID != want.TaskID ||
		decoded.FilterKey != want.FilterKey {
		t.Fatalf("decoded = %+v, want %+v", decoded, want)
	}
}

func TestSnapshotCursorRejectsWrongShape(t *testing.T) {
	cases := []string{
		`{"v":0,"c":"cns","u":"2026-12-08T10:15:28Z","t":"11111111-1111-4111-8111-111111111111","f":"` + testFilterKey + `"}`,
		`{"v":1,"c":"","u":"2026-12-08T10:15:28Z","t":"11111111-1111-4111-8111-111111111111","f":"` + testFilterKey + `"}`,
		`{"v":1,"c":"cns","u":"not-a-time","t":"11111111-1111-4111-8111-111111111111","f":"` + testFilterKey + `"}`,
		`{"v":1,"c":"cns","u":"2026-12-08T10:15:28Z","t":"not-a-uuid","f":"` + testFilterKey + `"}`,
		`{"v":1,"c":"cns","u":"2026-12-08T10:15:28Z","t":"11111111-1111-4111-8111-111111111111","f":"short"}`,
		`{"v":1,"c":"cns","u":"2026-12-08T10:15:28Z","t":"11111111-1111-4111-8111-111111111111","f":"` + testFilterKey + `","x":1}`,
	}
	for _, payload := range cases {
		value := snapshotCursorPrefix + base64.RawURLEncoding.EncodeToString([]byte(payload))
		if _, err := decodeSnapshotCursor(value); !errors.Is(err, errCursorMalformed) {
			t.Errorf("payload %q = %v", payload, err)
		}
	}
}

const testFilterKey = "0f1c9e8b7a6d5c4b3a291807f6e5d4c3b2a1908f7e6d5c4b3a291807f6e5d4c3"

func testSnapshotCursor() snapshotCursor {
	return snapshotCursor{
		Version:    42,
		ConsumerID: "cns_7f1e",
		UpdatedAt:  time.Date(2026, 12, 8, 10, 15, 28, 123456789, time.UTC),
		TaskID:     uuid.MustParse("11111111-1111-4111-8111-111111111111"),
		FilterKey:  testFilterKey,
	}
}

func decodeMustEvent(t *testing.T, value string) int64 {
	t.Helper()
	seq, err := decodeEventCursor(value)
	if err != nil {
		t.Fatalf("decodeEventCursor(%q): %v", value, err)
	}
	return seq
}

func decodeMustDelivery(t *testing.T, value string) int64 {
	t.Helper()
	seq, err := decodeDeliveryCursor(value)
	if err != nil {
		t.Fatalf("decodeDeliveryCursor(%q): %v", value, err)
	}
	return seq
}
