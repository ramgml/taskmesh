package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// FingerprintTarget holds the identifiers of the resources a command acts on.
// The same request key used against a different target MUST NOT replay the
// stored response of the original target (SPEC §19 IDEM-001).
type FingerprintTarget struct {
	TaskID     TaskID     `json:"task_id,omitempty"`
	RunID      RunID      `json:"run_id,omitempty"`
	ArtifactID ArtifactID `json:"artifact_id,omitempty"`
}

// RequestFingerprint is a canonical, transport-independent fingerprint of a
// command request.
//
// It combines the operation name, the transport-specific endpoint identity
// (normalized REST route or MCP tool name), the target resource identifiers
// and the canonical payload.
type RequestFingerprint struct {
	Operation string
	Endpoint  string
	Target    FingerprintTarget
	Payload   string
}

// NewRequestFingerprint builds a fingerprint from its parts. The payload is
// canonicalized as JSON so that key order and omitted zero values do not
// change the fingerprint.
func NewRequestFingerprint(operation, endpoint string, target FingerprintTarget, payload any) (RequestFingerprint, error) {
	canonical, err := canonicalPayload(payload)
	if err != nil {
		return RequestFingerprint{}, err
	}
	return RequestFingerprint{
		Operation: operation,
		Endpoint:  endpoint,
		Target:    target,
		Payload:   canonical,
	}, nil
}

// String renders the fingerprint in a stable, human readable form.
func (f RequestFingerprint) String() string {
	var b strings.Builder
	b.WriteString(f.Operation)
	b.WriteString("|")
	b.WriteString(f.Endpoint)
	b.WriteString("|")
	b.WriteString(string(f.Target.TaskID))
	b.WriteString("|")
	b.WriteString(string(f.Target.RunID))
	b.WriteString("|")
	b.WriteString(string(f.Target.ArtifactID))
	b.WriteString("|")
	b.WriteString(f.Payload)
	return b.String()
}

// Hash returns the SHA-256 hex digest of the fingerprint.
func (f RequestFingerprint) Hash() string {
	sum := sha256.Sum256([]byte(f.String()))
	return hex.EncodeToString(sum[:])
}

// Equal reports whether two fingerprints are identical.
func (f RequestFingerprint) Equal(other RequestFingerprint) bool {
	return f.String() == other.String()
}

// canonicalPayload renders a payload as canonical JSON: object keys sorted,
// no insignificant whitespace. Non-object payloads fall back to their JSON
// representation.
func canonicalPayload(payload any) (string, error) {
	if payload == nil {
		return "", nil
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return "", WrapError(CodeInvalidRequest, err, "payload cannot be encoded")
	}
	var generic any
	if err := json.Unmarshal(raw, &generic); err != nil {
		return "", WrapError(CodeInvalidRequest, err, "payload is not valid JSON")
	}
	return canonicalJSON(generic)
}

func canonicalJSON(value any) (string, error) {
	switch typed := value.(type) {
	case map[string]any:
		keys := make([]string, 0, len(typed))
		for key := range typed {
			keys = append(keys, key)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, key := range keys {
			encoded, err := canonicalJSON(typed[key])
			if err != nil {
				return "", err
			}
			parts = append(parts, fmt.Sprintf("%q:%s", key, encoded))
		}
		return "{" + strings.Join(parts, ",") + "}", nil
	case []any:
		parts := make([]string, 0, len(typed))
		for _, item := range typed {
			encoded, err := canonicalJSON(item)
			if err != nil {
				return "", err
			}
			parts = append(parts, encoded)
		}
		return "[" + strings.Join(parts, ",") + "]", nil
	default:
		raw, err := json.Marshal(value)
		if err != nil {
			return "", WrapError(CodeInvalidRequest, err, "payload cannot be encoded")
		}
		return string(raw), nil
	}
}
