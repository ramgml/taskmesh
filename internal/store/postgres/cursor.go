package postgres

import (
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Cursor is an opaque pagination cursor.
//
// TaskMesh uses keyset pagination: the cursor encodes the position of the
// last returned row, so that concurrent inserts never shift the window of
// already delivered rows (SPEC §20, ACC-011).
type Cursor struct {
	// CreatedAt is the creation timestamp of the last delivered row.
	CreatedAt time.Time `json:"created_at"`
	// ID is the identifier of the last delivered row. It breaks ties
	// between rows sharing the same timestamp.
	ID string `json:"id"`
}

// String renders the cursor value.
func (c Cursor) String() string {
	raw := c.CreatedAt.UTC().Format(time.RFC3339Nano) + "\x00" + c.ID
	return base64.RawURLEncoding.EncodeToString([]byte(raw))
}

// ParseCursor decodes a cursor value produced by Cursor.String.
func ParseCursor(value string) (Cursor, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return Cursor{}, errors.New("postgres: cursor must not be empty")
	}
	raw, err := base64.RawURLEncoding.DecodeString(trimmed)
	if err != nil {
		return Cursor{}, fmt.Errorf("postgres: decode cursor: %w", err)
	}
	parts := strings.SplitN(string(raw), "\x00", 2)
	if len(parts) != 2 {
		return Cursor{}, errors.New("postgres: malformed cursor")
	}
	createdAt, err := time.Parse(time.RFC3339Nano, parts[0])
	if err != nil {
		return Cursor{}, fmt.Errorf("postgres: parse cursor timestamp: %w", err)
	}
	return Cursor{CreatedAt: createdAt, ID: parts[1]}, nil
}

// EventCursor is the monotonic cursor of the task event stream.
//
// The value is the bigserial primary key of the event row. It is assigned by
// PostgreSQL, so the ordering of events never depends on a client clock
// (SPEC §25).
type EventCursor int64

// String renders the event cursor value.
func (c EventCursor) String() string { return strconv.FormatInt(int64(c), 10) }

// ParseEventCursor decodes an event cursor value.
func ParseEventCursor(value string) (EventCursor, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return 0, errors.New("postgres: event cursor must not be empty")
	}
	parsed, err := strconv.ParseInt(trimmed, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("postgres: parse event cursor: %w", err)
	}
	return EventCursor(parsed), nil
}
