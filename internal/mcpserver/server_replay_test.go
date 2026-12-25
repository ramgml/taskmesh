//go:build integration

package mcpserver_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Concurrent artifact_put calls with one request key and one payload create
// exactly one artifact, one stored file and the events of a single upload;
// every call gets the same response (SPEC IDEM-002, ACC-023).
func TestArtifactPutConcurrentReplaysCreateOneArtifact(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "concurrent artifact replay", "claim-1")
	content := []byte("the report")

	const workers = 8
	var wg sync.WaitGroup
	responses := make([]string, workers)
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			result, err := f.session.CallTool(context.Background(), &mcp.CallToolParams{
				Name:      "artifact_put",
				Arguments: artifactPutArgs(run.ID, "artifact-1", "report.txt", content),
			})
			if err != nil {
				errs[i] = err
				return
			}
			if result.IsError {
				errs[i] = errors.New(textOf(result))
				return
			}
			responses[i] = textOf(result)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("artifact_put %d: %v", i, err)
		}
		if responses[i] != responses[0] {
			t.Fatalf("call %d returned another response:\nwant: %s\ngot: %s",
				i, responses[0], responses[i])
		}
	}

	var artifact domain.Artifact
	if err := json.Unmarshal([]byte(responses[0]), &artifact); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", artifact.State)
	}

	if count := f.countArtifacts(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
	if count := f.countArtifactEvents(t, task.ID); count != 2 {
		t.Fatalf("artifact events = %d, want 2 (staged and finalized)", count)
	}
	if count := f.countStoredFiles(t); count != 1 {
		t.Fatalf("stored files = %d, want 1", count)
	}
}

// An MCP review keeps the finding ids supplied by the client, like the REST
// review does (SPEC FIND-013), and a replay with the same request key and
// the same payload returns the stored response instead of an
// idempotency_conflict (SPEC FIND-012).
func TestTaskReviewKeepsClientFindingIDsAndReplays(t *testing.T) {
	f := newFixture(t)

	var task domain.Task
	if err := json.Unmarshal([]byte(f.callOK(t, "task_create", map[string]any{
		"title":         "reviewed over MCP",
		"review_policy": string(domain.ReviewPolicyRequired),
	})), &task); err != nil {
		t.Fatalf("decode task: %v", err)
	}

	var claimed struct {
		Run domain.Run `json:"run"`
	}
	if err := json.Unmarshal([]byte(f.callOK(t, "task_claim", map[string]any{
		"task_id":     string(task.ID),
		"request_key": "claim-1",
	})), &claimed); err != nil {
		t.Fatalf("decode claim: %v", err)
	}

	f.callOK(t, "task_complete", map[string]any{
		"run_id":        string(claimed.Run.ID),
		"fencing_token": claimed.Run.FencingToken,
		"result":        map[string]any{"outcome": "success"},
	})

	findingIDs := []domain.ReviewFindingID{
		"11111111-1111-4111-8111-111111111111",
		"22222222-2222-4222-8222-222222222222",
	}
	reviewArgs := func() map[string]any {
		return map[string]any{
			"task_id":     string(task.ID),
			"run_id":      string(claimed.Run.ID),
			"decision":    string(domain.ReviewDecisionChangesRequested),
			"summary":     "needs changes",
			"request_key": "review-1",
			"findings": []any{
				map[string]any{
					"id": string(findingIDs[0]), "severity": "major",
					"path": "parser.go", "line": 12,
					"body": "the parser drops the last token", "required": true,
				},
				map[string]any{
					"id": string(findingIDs[1]), "severity": "minor",
					"body": "the error message is unclear", "required": false,
				},
			},
		}
	}

	first := f.callOK(t, "task_review", reviewArgs())
	var reviewed struct {
		Review domain.Review `json:"review"`
	}
	if err := json.Unmarshal([]byte(first), &reviewed); err != nil {
		t.Fatalf("decode review: %v", err)
	}
	if len(reviewed.Review.Findings) != len(findingIDs) {
		t.Fatalf("findings = %d, want %d", len(reviewed.Review.Findings), len(findingIDs))
	}
	for i, id := range findingIDs {
		if reviewed.Review.Findings[i].ID != id {
			t.Fatalf("finding %d id = %s, want the client supplied %s", i, reviewed.Review.Findings[i].ID, id)
		}
	}
	if reviewed.Review.Findings[0].Severity != "major" ||
		reviewed.Review.Findings[0].Body != "the parser drops the last token" {
		t.Fatalf("finding = %+v", reviewed.Review.Findings[0])
	}

	replay := f.callOK(t, "task_review", reviewArgs())
	if replay != first {
		t.Fatalf("the replay returned another response:\nfirst:  %s\nreplay: %s", first, replay)
	}

	var reviews int
	if err := f.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID).Scan(&reviews); err != nil {
		t.Fatalf("count reviews: %v", err)
	}
	if reviews != 1 {
		t.Fatalf("reviews = %d, want 1", reviews)
	}
}

// The artifact replay survives a restart of the MCP server: a rebuilt server
// and a new client session over the same database and the same artifact
// storage return the same artifact and read its content (SPEC IDEM-002,
// ACC-023).
func TestArtifactPutReplaySurvivesARestart(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "artifact replay after a restart", "claim-1")
	content := []byte("the report")

	first := f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))

	var artifact domain.Artifact
	if err := json.Unmarshal([]byte(first), &artifact); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", artifact.State)
	}

	// A restarted server keeps the pool and the storage root but builds new
	// services, a new handler and a new client session.
	f.start(t)

	replay := f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))
	if replay != first {
		t.Fatalf("the replay returned another response:\nfirst:  %s\nreplay: %s", first, replay)
	}

	var replayed domain.Artifact
	if err := json.Unmarshal([]byte(replay), &replayed); err != nil {
		t.Fatalf("decode replayed artifact: %v", err)
	}
	if replayed.ID != artifact.ID {
		t.Fatalf("artifact = %s, want the stored %s", replayed.ID, artifact.ID)
	}

	if count := f.countArtifacts(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
	if count := f.countArtifactEvents(t, task.ID); count != 2 {
		t.Fatalf("artifact events = %d, want 2 (staged and finalized)", count)
	}
	if count := f.countStoredFiles(t); count != 1 {
		t.Fatalf("stored files = %d, want 1", count)
	}

	var downloaded struct {
		Artifact domain.Artifact `json:"artifact"`
		Content  string          `json:"content"`
	}
	if err := json.Unmarshal([]byte(f.callOK(t, "artifact_get", map[string]any{
		"artifact_id": string(artifact.ID),
	})), &downloaded); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	decoded, err := base64.StdEncoding.DecodeString(downloaded.Content)
	if err != nil {
		t.Fatalf("decode content: %v", err)
	}
	if string(decoded) != string(content) {
		t.Fatalf("content = %q, want %q", decoded, content)
	}
	if downloaded.Artifact.SHA256 != sha256Hex(content) {
		t.Fatalf("sha256 = %q, want %q", downloaded.Artifact.SHA256, sha256Hex(content))
	}
}

// A second MCP review resolves a subset of the findings of the first
// changes_requested review; task_get exposes them on the new review
// (SPEC FIND-014).
func TestTaskReviewResolvesPreviousFindingsOverMCP(t *testing.T) {
	f := newFixture(t)

	var task domain.Task
	if err := json.Unmarshal([]byte(f.callOK(t, "task_create", map[string]any{
		"title": "resolved over MCP", "review_policy": string(domain.ReviewPolicyRequired),
	})), &task); err != nil {
		t.Fatalf("decode task: %v", err)
	}

	claimAndComplete := func(key string) domain.Run {
		var claimed struct {
			Run domain.Run `json:"run"`
		}
		if err := json.Unmarshal([]byte(f.callOK(t, "task_claim", map[string]any{
			"task_id": string(task.ID), "request_key": key,
		})), &claimed); err != nil {
			t.Fatalf("decode claim %s: %v", key, err)
		}
		f.callOK(t, "task_complete", map[string]any{
			"run_id": string(claimed.Run.ID), "fencing_token": claimed.Run.FencingToken,
			"result": map[string]any{"outcome": "success"},
		})
		return claimed.Run
	}

	findingIDs := []string{
		"11111111-1111-4111-8111-111111111111",
		"22222222-2222-4222-8222-222222222222",
	}
	first := claimAndComplete("claim-1")
	f.callOK(t, "task_review", map[string]any{
		"task_id": string(task.ID), "run_id": string(first.ID),
		"decision": string(domain.ReviewDecisionChangesRequested), "summary": "fix",
		"request_key": "review-1",
		"findings": []any{
			map[string]any{"id": findingIDs[0], "severity": "major", "body": "one", "required": true},
			map[string]any{"id": findingIDs[1], "severity": "major", "body": "two", "required": true},
		},
	})

	second := claimAndComplete("claim-2")
	// An unknown resolved id is rejected over MCP as well.
	result := f.call(t, "task_review", map[string]any{
		"task_id": string(task.ID), "run_id": string(second.ID),
		"decision": string(domain.ReviewDecisionApproved), "summary": "fixed",
		"resolved_finding_ids": []any{"33333333-3333-4333-8333-333333333333"},
	})
	if code := f.errorCode(t, result); code != string(domain.CodeInvalidRequest) {
		t.Fatalf("unknown resolved id code = %s, want invalid_request", code)
	}

	var reviewed struct {
		Review domain.Review `json:"review"`
	}
	if err := json.Unmarshal([]byte(f.callOK(t, "task_review", map[string]any{
		"task_id": string(task.ID), "run_id": string(second.ID),
		"decision": string(domain.ReviewDecisionApproved), "summary": "fixed",
		"request_key":          "review-2",
		"resolved_finding_ids": []any{findingIDs[1]},
	})), &reviewed); err != nil {
		t.Fatalf("decode review: %v", err)
	}
	if len(reviewed.Review.ResolvedFindingIDs) != 1 ||
		reviewed.Review.ResolvedFindingIDs[0] != domain.ReviewFindingID(findingIDs[1]) {
		t.Fatalf("resolved = %v", reviewed.Review.ResolvedFindingIDs)
	}

	var detail struct {
		LastReview domain.Review `json:"last_review"`
	}
	if err := json.Unmarshal([]byte(f.callOK(t, "task_get", map[string]any{
		"task_id": string(task.ID),
	})), &detail); err != nil {
		t.Fatalf("decode task_get: %v", err)
	}
	if len(detail.LastReview.ResolvedFindingIDs) != 1 ||
		detail.LastReview.ResolvedFindingIDs[0] != domain.ReviewFindingID(findingIDs[1]) {
		t.Fatalf("task_get resolved = %v", detail.LastReview.ResolvedFindingIDs)
	}
}
