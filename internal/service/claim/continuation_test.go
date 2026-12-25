package claim_test

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
)

// TestContinuationJSONShape checks the wire shape of the FIND-004 block:
// head_commit is present and null without a Git head, and findings is an
// array rather than null.
func TestContinuationJSONShape(t *testing.T) {
	result := claim.Result{
		Claimed: true,
		Continuation: &claim.Continuation{
			ReviewID:        domain.NewReviewID(),
			ContinuationOf:  domain.NewRunID(),
			TaskRevision:    3,
			ContentRevision: 3,
			Summary:         "fix it",
			Findings:        []domain.ReviewFinding{},
		},
	}

	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(encoded, &payload); err != nil {
		t.Fatalf("Unmarshal: %v", err)
	}
	block, ok := payload["continuation"].(map[string]any)
	if !ok {
		t.Fatalf("continuation = %v, want an object", payload["continuation"])
	}
	for _, key := range []string{"review_id", "continuation_of", "task_revision", "content_revision", "summary", "findings"} {
		if _, ok := block[key]; !ok {
			t.Fatalf("continuation misses %q: %v", key, block)
		}
	}
	if got := block["content_revision"]; got != float64(3) {
		t.Fatalf("content_revision = %v, want 3 (alias of task_revision)", got)
	}
	if head, present := block["head_commit"]; !present || head != nil {
		t.Fatalf("head_commit = %v (present=%v), want explicit null", head, present)
	}
	if findings, ok := block["findings"].([]any); !ok || len(findings) != 0 {
		t.Fatalf("findings = %v, want an empty array", block["findings"])
	}
}

// TestContinuationJSONWithHeadCommit checks that a recorded head commit
// is carried as a string.
func TestContinuationJSONWithHeadCommit(t *testing.T) {
	head := "0123456789abcdef0123456789abcdef01234567"
	result := claim.Result{
		Claimed: true,
		Continuation: &claim.Continuation{
			ReviewID:        domain.NewReviewID(),
			ContinuationOf:  domain.NewRunID(),
			TaskRevision:    1,
			ContentRevision: 1,
			HeadCommit:      &head,
			Summary:         "fix it",
			Findings: []domain.ReviewFinding{
				{ID: domain.NewReviewFindingID(), Severity: "major", Body: "fix the bug", Required: true},
			},
		},
	}

	encoded, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if !strings.Contains(string(encoded), `"head_commit":"`+head+`"`) {
		t.Fatalf("head commit missing from %s", encoded)
	}
	if !strings.Contains(string(encoded), `"findings":[{`) {
		t.Fatalf("findings missing from %s", encoded)
	}
}

// TestResultWithoutContinuationOmitsTheBlock checks that an ordinary
// claim carries no continuation key at all.
func TestResultWithoutContinuationOmitsTheBlock(t *testing.T) {
	encoded, err := json.Marshal(claim.Result{Claimed: true})
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	if strings.Contains(string(encoded), "continuation") {
		t.Fatalf("ordinary claim must omit continuation: %s", encoded)
	}
}
