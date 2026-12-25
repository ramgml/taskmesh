package githandoff_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
)

// jsonSHA is a full commit SHA used by the JSON key checks.
const jsonSHA = "0123456789abcdef0123456789abcdef01234567"

// ptrString returns a pointer to a copy of value.
func ptrString(value string) *string {
	return &value
}

// TestReviewerHandoffJSONKeysAreLowerCase checks that the top-level
// findings and the Git scalars serialize with the lower-case keys of the
// GitHandoffReadModel schema, and that the nullable fields are present as
// null without a Git handoff or a review (FIND-006, FIND-007).
func TestReviewerHandoffJSONKeysAreLowerCase(t *testing.T) {
	handoff := githandoff.ReviewerHandoff{
		ContentRevision: 7,
		BaseCommit:      ptrString(jsonSHA),
		TargetBranch:    ptrString("main"),
		Findings: []domain.ReviewFinding{
			{ID: domain.NewReviewFindingID(), Severity: "major", Body: "fix it", Required: true},
		},
	}

	encoded, err := json.Marshal(handoff)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	body := string(encoded)

	for _, key := range []string{
		`"git_available":false`,
		`"profile":null`,
		`"handoff":null`,
		`"base_commit":"` + jsonSHA + `"`,
		`"target_branch":"main"`,
		`"findings":[{`,
		`"head_commit":null`,
		`"delivery":null`,
		`"result_ref":null`,
		`"verification":null`,
		`"content_revision":7`,
		`"review":null`,
		`"review_id":null`,
		`"summary":null`,
	} {
		if !strings.Contains(body, key) {
			t.Fatalf("the JSON must contain %s: %s", key, body)
		}
	}
	for _, key := range []string{`"Findings":`, `"BaseCommit":`, `"TargetBranch":`} {
		if strings.Contains(body, key) {
			t.Fatalf("the JSON must not contain the capitalized key %s: %s", key, body)
		}
	}
}
