package httpapi

// Opaque cursor codecs (API-009, OBSERVER_IMPLEMENTATION_NOTES §5).
//
// Every cursor is a typed opaque value: a visible prefix plus base64url
// (without padding) of a compact JSON payload. A cursor of another type, a
// malformed payload, a negative sequence and a snapshot cursor of another
// consumer, another version or another filter binding are rejected by the
// handlers with invalid_request.

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"
	"time"

	"github.com/google/uuid"
)

const (
	eventCursorPrefix    = "evt1_"
	deliveryCursorPrefix = "dlv1_"
	snapshotCursorPrefix = "snp1_"
)

var (
	errCursorMalformed  = errors.New("cursor is malformed")
	snapshotFilterChars = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// sequencePayload is the shared payload of event_cursor and delivery_cursor.
type sequencePayload struct {
	Seq int64 `json:"seq"`
}

// encodeSequenceCursor builds a cursor of the given type from a sequence.
func encodeSequenceCursor(prefix string, seq int64) string {
	raw, err := json.Marshal(sequencePayload{Seq: seq})
	if err != nil {
		// A sequencePayload always marshals; this branch is unreachable.
		panic(err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(raw)
}

// decodeSequenceCursor decodes a cursor of the expected type. A cursor with a
// different prefix, invalid base64, invalid JSON, unknown fields or a
// negative sequence is rejected.
func decodeSequenceCursor(prefix, value string) (int64, error) {
	payload, err := decodeCursorPayload(prefix, value)
	if err != nil {
		return 0, err
	}
	var body sequencePayload
	if err := strictUnmarshal(payload, &body); err != nil {
		return 0, fmt.Errorf("%w: %v", errCursorMalformed, err)
	}
	if body.Seq < 0 {
		return 0, fmt.Errorf("%w: negative sequence", errCursorMalformed)
	}
	return body.Seq, nil
}

// encodeEventCursor builds an opaque event_cursor.
func encodeEventCursor(seq int64) string {
	return encodeSequenceCursor(eventCursorPrefix, seq)
}

// decodeEventCursor decodes an event_cursor.
func decodeEventCursor(value string) (int64, error) {
	return decodeSequenceCursor(eventCursorPrefix, value)
}

// encodeDeliveryCursor builds an opaque delivery_cursor.
func encodeDeliveryCursor(seq int64) string {
	return encodeSequenceCursor(deliveryCursorPrefix, seq)
}

// decodeDeliveryCursor decodes a delivery_cursor.
func decodeDeliveryCursor(value string) (int64, error) {
	return decodeSequenceCursor(deliveryCursorPrefix, value)
}

// snapshotPayload is the payload of a snapshot_cursor (§5).
type snapshotCursorPayload struct {
	Version    int64  `json:"v"`
	ConsumerID string `json:"c"`
	UpdatedAt  string `json:"u"`
	TaskID     string `json:"t"`
	FilterKey  string `json:"f"`
}

// snapshotCursor is the decoded position inside one snapshot version.
type snapshotCursor struct {
	Version    int64
	ConsumerID string
	UpdatedAt  time.Time
	TaskID     uuid.UUID
	FilterKey  string
}

// encodeSnapshotCursor builds an opaque snapshot_cursor.
func encodeSnapshotCursor(cursor snapshotCursor) string {
	raw, err := json.Marshal(snapshotCursorPayload{
		Version:    cursor.Version,
		ConsumerID: cursor.ConsumerID,
		UpdatedAt:  cursor.UpdatedAt.UTC().Format(time.RFC3339Nano),
		TaskID:     cursor.TaskID.String(),
		FilterKey:  cursor.FilterKey,
	})
	if err != nil {
		panic(err)
	}
	return snapshotCursorPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

// decodeSnapshotCursor decodes a snapshot_cursor and validates its shape.
func decodeSnapshotCursor(value string) (snapshotCursor, error) {
	payload, err := decodeCursorPayload(snapshotCursorPrefix, value)
	if err != nil {
		return snapshotCursor{}, err
	}
	var body snapshotCursorPayload
	if err := strictUnmarshal(payload, &body); err != nil {
		return snapshotCursor{}, fmt.Errorf("%w: %v", errCursorMalformed, err)
	}
	if body.Version <= 0 {
		return snapshotCursor{}, fmt.Errorf("%w: invalid snapshot version", errCursorMalformed)
	}
	if body.ConsumerID == "" {
		return snapshotCursor{}, fmt.Errorf("%w: missing consumer", errCursorMalformed)
	}
	updatedAt, err := time.Parse(time.RFC3339Nano, body.UpdatedAt)
	if err != nil {
		return snapshotCursor{}, fmt.Errorf("%w: invalid updated_at", errCursorMalformed)
	}
	taskID, err := uuid.Parse(body.TaskID)
	if err != nil {
		return snapshotCursor{}, fmt.Errorf("%w: invalid task_id", errCursorMalformed)
	}
	if !snapshotFilterChars.MatchString(body.FilterKey) {
		return snapshotCursor{}, fmt.Errorf("%w: invalid filter key", errCursorMalformed)
	}
	return snapshotCursor{
		Version:    body.Version,
		ConsumerID: body.ConsumerID,
		UpdatedAt:  updatedAt.UTC(),
		TaskID:     taskID,
		FilterKey:  body.FilterKey,
	}, nil
}

// decodeCursorPayload verifies the prefix and decodes the base64 payload.
func decodeCursorPayload(prefix, value string) ([]byte, error) {
	if len(value) <= len(prefix) || value[:len(prefix)] != prefix {
		return nil, fmt.Errorf("%w: expected the %s prefix", errCursorMalformed, prefix)
	}
	raw, err := base64.RawURLEncoding.DecodeString(value[len(prefix):])
	if err != nil || len(raw) == 0 {
		return nil, fmt.Errorf("%w: invalid base64", errCursorMalformed)
	}
	return raw, nil
}

// strictUnmarshal decodes a compact JSON object, rejecting unknown fields and
// trailing data.
func strictUnmarshal(payload []byte, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(payload))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		return errors.New("trailing data")
	}
	return nil
}
