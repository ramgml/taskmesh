package httpapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"

	"github.com/google/uuid"
)

// checkQuery rejects unknown and duplicated query parameters (API-002).
// It returns details for the error envelope and false when the query is
// invalid.
func checkQuery(values url.Values, allowed map[string]bool) (map[string]any, bool) {
	for name, entries := range values {
		if !allowed[name] {
			return map[string]any{"query_parameter": name}, false
		}
		if len(entries) > 1 {
			return map[string]any{"query_parameter": name, "reason": "duplicated"}, false
		}
	}
	return nil, true
}

// parseLimit parses the list limit: 1..200, default 50 (API-008).
func parseLimit(values url.Values) (int, error) {
	raw := values.Get("limit")
	if raw == "" {
		return 50, nil
	}
	limit, err := strconv.Atoi(raw)
	if err != nil || limit < 1 || limit > 200 {
		return 0, fmt.Errorf("limit must be an integer between 1 and 200")
	}
	return limit, nil
}

// parseProjectID parses an optional UUID query parameter.
func parseProjectID(values url.Values, name string) (*uuid.UUID, error) {
	raw := values.Get(name)
	if raw == "" {
		return nil, nil
	}
	projectID, err := uuid.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("%s must be a UUID", name)
	}
	return &projectID, nil
}

// decodeStrictBody decodes a JSON body, rejecting unknown fields and trailing
// data (API-002). A body over the limit is invalid_request (API-008).
func (h *handler) decodeStrictBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		var maxBytes *http.MaxBytesError
		if errors.As(err, &maxBytes) {
			invalidRequest(w, "the request body is too large", nil)
			return false
		}
		invalidRequest(w, "the request body must be a valid JSON object", nil)
		return false
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		invalidRequest(w, "the request body must contain one JSON object", nil)
		return false
	}
	return true
}

// requireMethod answers 404 for any other method of a known path, so a probe
// cannot distinguish an existing path from a missing one.
func requireMethod(w http.ResponseWriter, r *http.Request, method string) bool {
	if r.Method != method {
		writeError(w, codeNotFound, "the requested path does not exist", nil)
		return false
	}
	return true
}
