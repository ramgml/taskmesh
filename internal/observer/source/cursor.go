package source

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
)

// ReadCursorPrefix is the version prefix of the durable read cursor (§5).
// The cursor is internal to the observer and never returned to consumers.
const ReadCursorPrefix = "src1_"

// EncodeReadCursor renders observer_state.read_cursor as the internal opaque
// src1_<base64url({"cursor":"<n>"})> value.
func EncodeReadCursor(cursor int64) string {
	payload, _ := json.Marshal(struct {
		Cursor string `json:"cursor"`
	}{Cursor: strconv.FormatInt(cursor, 10)})
	return ReadCursorPrefix + base64.RawURLEncoding.EncodeToString(payload)
}

// DecodeReadCursor parses an internal read cursor. Only the exact src1_
// encoding is accepted; a malformed value is an error, never a zero cursor.
func DecodeReadCursor(value string) (int64, error) {
	if !strings.HasPrefix(value, ReadCursorPrefix) {
		return 0, fmt.Errorf("source: read cursor does not start with %q", ReadCursorPrefix)
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(value, ReadCursorPrefix))
	if err != nil {
		return 0, fmt.Errorf("source: decode read cursor: %w", err)
	}

	var payload struct {
		Cursor string `json:"cursor"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return 0, fmt.Errorf("source: decode read cursor payload: %w", err)
	}
	cursor, err := strconv.ParseInt(payload.Cursor, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("source: decode read cursor value: %w", err)
	}
	if cursor < 0 {
		return 0, fmt.Errorf("source: read cursor must be non-negative")
	}
	return cursor, nil
}
