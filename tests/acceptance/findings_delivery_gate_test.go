//go:build integration

package acceptance

import (
	"fmt"
	"net/http"
	"reflect"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/commands"
)

// TestContentRevisionLifecycleSemanticsRESTAndMCP covers FIND-002/REWORK-002
// on both transports: Task.revision is the lifecycle version and grows on
// claim/complete/review while Task.content_revision grows only on a
// substantive PATCH; a run and its review bind to the content token and a
// review with the lifecycle revision is rejected.
func TestContentRevisionLifecycleSemanticsRESTAndMCP(t *testing.T) {
	f := newFindingsFixture(t)

	task := f.createTask("workerA", map[string]any{
		"title":         "content versioned",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	if task.Revision != 1 || task.ContentRevision != 1 {
		t.Fatalf("created revision/content = %d/%d, want 1/1",
			task.Revision, task.ContentRevision)
	}

	// A substantive PATCH grows both numbers.
	patchedData := f.httpOK("workerA", http.MethodPatch,
		"/v1/tasks/"+string(task.ID), map[string]any{
			"expected_revision": task.Revision,
			"title":             "content versioned v2",
		})
	var patched domain.Task
	fdDecode(t, patchedData, &patched)
	if patched.Revision != 2 || patched.ContentRevision != 2 {
		t.Fatalf("patched revision/content = %d/%d, want 2/2",
			patched.Revision, patched.ContentRevision)
	}

	claimed1, rawClaim1 := f.claimREST("workerA", &task.ID, "content-claim-1")
	if !claimed1.Claimed || claimed1.Run == nil {
		t.Fatalf("first claim failed: %s", rawClaim1)
	}
	if claimed1.Run.TaskRevision != 2 {
		t.Fatalf("run.task_revision = %d, want content revision 2", claimed1.Run.TaskRevision)
	}
	if claimed1.Run.TaskSnapshot.ContentRevision != 2 || claimed1.Run.TaskSnapshot.Revision != 2 {
		t.Fatalf("run snapshot revision/content = %d/%d, want 2/2",
			claimed1.Run.TaskSnapshot.Revision, claimed1.Run.TaskSnapshot.ContentRevision)
	}
	if claimed1.Run.TaskLifecycleRevision == nil || *claimed1.Run.TaskLifecycleRevision != 2 {
		t.Fatalf("run task_lifecycle_revision = %v, want 2",
			claimed1.Run.TaskLifecycleRevision)
	}
	if claimed1.Task.Revision != 3 || claimed1.Task.ContentRevision != 2 {
		t.Fatalf("after claim revision/content = %d/%d, want 3/2",
			claimed1.Task.Revision, claimed1.Task.ContentRevision)
	}

	completed1 := f.completeREST("workerA", *claimed1.Run,
		map[string]any{"outcome": "success"}, "content-complete-1")
	if completed1.Task.Revision != 4 || completed1.Task.ContentRevision != 2 {
		t.Fatalf("after complete revision/content = %d/%d, want 4/2",
			completed1.Task.Revision, completed1.Task.ContentRevision)
	}

	// The task is now in review: neither the lifecycle revision nor a stale
	// content token is accepted as task_revision, and no review is created.
	reviewsBefore := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID)
	badTokens := map[string]int64{
		"lifecycle revision":     completed1.Task.Revision,
		"stale content revision": completed1.Task.ContentRevision + 1,
	}
	for name, token := range badTokens {
		_, _, body := f.httpError("reviewer", http.MethodPost,
			fmt.Sprintf("/v1/tasks/%s/review", task.ID), map[string]any{
				"run_id":        string(claimed1.Run.ID),
				"task_revision": token,
				"decision":      string(domain.ReviewDecisionApproved),
				"summary":       "wrong token " + name,
				"findings":      []map[string]any{},
				"request_key":   "content-bad-rest-" + strings.ReplaceAll(name, " ", "-"),
			}, []int{http.StatusConflict}, string(domain.CodeInvalidState))
		if !strings.Contains(string(body), "content revision") {
			t.Fatalf("REST %s rejection must name the content revision check: %s", name, body)
		}
	}
	f.mcpError("reviewer", "task_review", map[string]any{
		"task_id":       string(task.ID),
		"run_id":        string(claimed1.Run.ID),
		"task_revision": completed1.Task.Revision,
		"decision":      string(domain.ReviewDecisionApproved),
		"summary":       "lifecycle token over MCP",
		"findings":      []map[string]any{},
		"request_key":   "content-bad-mcp-lifecycle",
	}, string(domain.CodeInvalidState))
	if reviews := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID); reviews != reviewsBefore {
		t.Fatalf("rejected review created a row: %d -> %d", reviewsBefore, reviews)
	}

	// The content token is accepted; the review transition grows only the
	// lifecycle revision.
	review1 := f.reviewREST("reviewer", task.ID, claimed1.Run.ID,
		completed1.Task.ContentRevision, "", string(domain.ReviewDecisionChangesRequested),
		"needs rework", []map[string]any{}, "content-review-1")
	if review1.Review.TaskRevision != 2 || review1.Review.ContentRevision != 2 {
		t.Fatalf("review task_revision/content_revision = %d/%d, want 2/2",
			review1.Review.TaskRevision, review1.Review.ContentRevision)
	}
	if review1.Task.Revision != 5 || review1.Task.ContentRevision != 2 {
		t.Fatalf("after changes_requested revision/content = %d/%d, want 5/2",
			review1.Task.Revision, review1.Task.ContentRevision)
	}

	claimed2, rawClaim2 := f.claimREST("workerA", &task.ID, "content-claim-2")
	if !claimed2.Claimed || claimed2.Run == nil || claimed2.Continuation == nil {
		t.Fatalf("continuation claim failed: %s", rawClaim2)
	}
	if claimed2.Run.TaskRevision != 2 ||
		claimed2.Run.TaskSnapshot.ContentRevision != 2 ||
		claimed2.Run.TaskSnapshot.Revision != 5 {
		t.Fatalf("continuation run/snapshot = run %d, snapshot %d/%d, want content 2 and lifecycle 5",
			claimed2.Run.TaskRevision, claimed2.Run.TaskSnapshot.Revision,
			claimed2.Run.TaskSnapshot.ContentRevision)
	}
	if claimed2.Run.TaskLifecycleRevision == nil || *claimed2.Run.TaskLifecycleRevision != 5 {
		t.Fatalf("continuation run task_lifecycle_revision = %v, want 5",
			claimed2.Run.TaskLifecycleRevision)
	}
	if claimed2.Continuation.TaskRevision != 2 || claimed2.Continuation.ContentRevision != 2 {
		t.Fatalf("continuation token = %d/%d, want historical content 2",
			claimed2.Continuation.TaskRevision, claimed2.Continuation.ContentRevision)
	}
	if claimed2.Task.Revision != 6 || claimed2.Task.ContentRevision != 2 {
		t.Fatalf("after continuation claim revision/content = %d/%d, want 6/2",
			claimed2.Task.Revision, claimed2.Task.ContentRevision)
	}

	completed2 := f.completeREST("workerA", *claimed2.Run,
		map[string]any{"outcome": "success"}, "content-complete-2")
	if completed2.Task.Revision != 7 || completed2.Task.ContentRevision != 2 {
		t.Fatalf("after second complete revision/content = %d/%d, want 7/2",
			completed2.Task.Revision, completed2.Task.ContentRevision)
	}

	approvedRaw := f.mcpOK("reviewer", "task_review", map[string]any{
		"task_id":       string(task.ID),
		"run_id":        string(claimed2.Run.ID),
		"task_revision": completed2.Task.ContentRevision,
		"decision":      string(domain.ReviewDecisionApproved),
		"summary":       "approved",
		"findings":      []map[string]any{},
		"request_key":   "content-review-2",
	})
	var approved commands.ReviewResult
	fdDecode(t, []byte(approvedRaw), &approved)
	if approved.Review.TaskRevision != 2 || approved.Review.ContentRevision != 2 {
		t.Fatalf("MCP approved review task_revision/content_revision = %d/%d, want 2/2",
			approved.Review.TaskRevision, approved.Review.ContentRevision)
	}
	if approved.Task.Status != domain.TaskStatusDone ||
		approved.Task.Revision != 8 || approved.Task.ContentRevision != 2 {
		t.Fatalf("MCP approved task status/revision/content = %q/%d/%d, want done/8/2",
			approved.Task.Status, approved.Task.Revision, approved.Task.ContentRevision)
	}

	finalREST := f.taskREST("workerA", task.ID)
	finalMCP := f.taskMCP("workerA", task.ID)
	for name, detail := range map[string]fdTaskDetail{"REST": finalREST, "MCP": finalMCP} {
		if detail.Task.Revision != 8 || detail.Task.ContentRevision != 2 {
			t.Fatalf("%s final revision/content = %d/%d, want 8/2",
				name, detail.Task.Revision, detail.Task.ContentRevision)
		}
		if detail.LastReview == nil || detail.LastReview.ID != approved.Review.ID ||
			detail.LastReview.TaskRevision != 2 || detail.LastReview.ContentRevision != 2 {
			t.Fatalf("%s final last_review = %+v", name, detail.LastReview)
		}
	}
}

// TestFindingsDeliveryReviewsLimitRESTAndMCP covers FIND-003: reviews is
// bounded by reviews_limit, newest first, last_review always matches the
// first returned review, and invalid limits are rejected on both transports.
func TestFindingsDeliveryReviewsLimitRESTAndMCP(t *testing.T) {
	f := newFindingsFixture(t)

	task := f.createTask("workerA", map[string]any{
		"title":         "reviews limit",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	var reviewIDs []domain.ReviewID
	for i := 1; i <= 3; i++ {
		claimed, raw := f.claimREST("workerA", &task.ID, fmt.Sprintf("limit-claim-%d", i))
		if !claimed.Claimed || claimed.Run == nil {
			t.Fatalf("limit claim %d failed: %s", i, raw)
		}
		completed := f.completeREST("workerA", *claimed.Run,
			map[string]any{"outcome": "success"}, fmt.Sprintf("limit-complete-%d", i))
		decision := domain.ReviewDecisionChangesRequested
		if i == 3 {
			decision = domain.ReviewDecisionApproved
		}
		review := f.reviewREST("reviewer", task.ID, claimed.Run.ID,
			completed.Task.ContentRevision, "", string(decision),
			fmt.Sprintf("limit review %d", i), []map[string]any{},
			fmt.Sprintf("limit-review-%d", i))
		reviewIDs = append(reviewIDs, review.Review.ID)
	}
	newest, second, oldest := reviewIDs[2], reviewIDs[1], reviewIDs[0]

	readREST := func(limit string) fdTaskDetail {
		t.Helper()
		path := "/v1/tasks/" + string(task.ID)
		if limit != "" {
			path += "?reviews_limit=" + limit
		}
		data := f.httpOK("workerA", http.MethodGet, path, nil)
		var detail fdTaskDetail
		fdDecode(t, data, &detail)
		return detail
	}
	readMCP := func(limit any) fdTaskDetail {
		t.Helper()
		args := map[string]any{"task_id": string(task.ID)}
		if limit != nil {
			args["reviews_limit"] = limit
		}
		text := f.mcpOK("workerA", "task_get", args)
		var detail fdTaskDetail
		fdDecode(t, []byte(text), &detail)
		return detail
	}

	fullREST := readREST("")
	fullMCP := readMCP(nil)
	for name, detail := range map[string]fdTaskDetail{"REST": fullREST, "MCP": fullMCP} {
		if len(detail.Reviews) != 3 {
			t.Fatalf("%s default reviews = %d, want 3", name, len(detail.Reviews))
		}
		if detail.Reviews[0].ID != newest || detail.Reviews[1].ID != second ||
			detail.Reviews[2].ID != oldest {
			t.Fatalf("%s default review order = [%s %s %s], want [%s %s %s]",
				name, detail.Reviews[0].ID, detail.Reviews[1].ID, detail.Reviews[2].ID,
				newest, second, oldest)
		}
		if detail.LastReview == nil || detail.LastReview.ID != newest {
			t.Fatalf("%s default last_review = %+v, want %s", name, detail.LastReview, newest)
		}
	}
	if !reflect.DeepEqual(fullREST.Reviews, fullMCP.Reviews) {
		t.Fatalf("default reviews parity mismatch: REST=%+v MCP=%+v",
			fullREST.Reviews, fullMCP.Reviews)
	}

	oneREST, oneMCP := readREST("1"), readMCP(1)
	twoREST, twoMCP := readREST("2"), readMCP(2)
	maxREST, maxMCP := readREST("500"), readMCP(500)
	cases := []struct {
		name       string
		detail     fdTaskDetail
		wantIDs    []domain.ReviewID
		wantLastID domain.ReviewID
	}{
		{"REST limit=1", oneREST, []domain.ReviewID{newest}, newest},
		{"MCP limit=1", oneMCP, []domain.ReviewID{newest}, newest},
		{"REST limit=2", twoREST, []domain.ReviewID{newest, second}, newest},
		{"MCP limit=2", twoMCP, []domain.ReviewID{newest, second}, newest},
		{"REST limit=500", maxREST, []domain.ReviewID{newest, second, oldest}, newest},
		{"MCP limit=500", maxMCP, []domain.ReviewID{newest, second, oldest}, newest},
	}
	for _, item := range cases {
		if len(item.detail.Reviews) != len(item.wantIDs) {
			t.Fatalf("%s reviews = %d, want %d", item.name,
				len(item.detail.Reviews), len(item.wantIDs))
		}
		for i, wantID := range item.wantIDs {
			if item.detail.Reviews[i].ID != wantID {
				t.Fatalf("%s reviews[%d] = %s, want %s",
					item.name, i, item.detail.Reviews[i].ID, wantID)
			}
		}
		if item.detail.LastReview == nil || item.detail.LastReview.ID != item.wantLastID {
			t.Fatalf("%s last_review = %+v, want %s",
				item.name, item.detail.LastReview, item.wantLastID)
		}
		if !reflect.DeepEqual(item.detail.LastReview, &item.detail.Reviews[0]) {
			t.Fatalf("%s last_review differs from reviews[0]", item.name)
		}
	}
	if !reflect.DeepEqual(oneREST.Reviews, oneMCP.Reviews) ||
		!reflect.DeepEqual(twoREST.Reviews, twoMCP.Reviews) {
		t.Fatalf("reviews_limit parity mismatch between REST and MCP")
	}

	for _, limit := range []string{"0", "501", "abc"} {
		_, _, body := f.httpError("workerA", http.MethodGet,
			fmt.Sprintf("/v1/tasks/%s?reviews_limit=%s", task.ID, limit), nil,
			[]int{http.StatusBadRequest}, string(domain.CodeInvalidRequest))
		if strings.Contains(string(body), "limit review") {
			t.Fatalf("invalid REST reviews_limit=%s leaked reviews: %s", limit, body)
		}
	}
	for _, limit := range []any{0, 501, 1.5, "abc"} {
		f.mcpError("workerA", "task_get", map[string]any{
			"task_id":       string(task.ID),
			"reviews_limit": limit,
		}, string(domain.CodeInvalidRequest))
	}

	// The invalid requests did not create or remove reviews.
	if reviews := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID); reviews != 3 {
		t.Fatalf("stored reviews after invalid limits = %d, want 3", reviews)
	}
}

// TestFindingsDeliveryResolvedFindingIDsRESTAndMCP covers FIND-014 end to
// end on both transports: changes_requested findings are closed by the
// approving review through resolved_finding_ids and task_get last_review
// exposes the same ids while the old review keeps an empty list.
func TestFindingsDeliveryResolvedFindingIDsRESTAndMCP(t *testing.T) {
	f := newFindingsFixture(t)

	// REST chain.
	restTask := f.createTask("workerA", map[string]any{
		"title":         "resolved REST",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	restFirst, _ := f.claimREST("workerA", &restTask.ID, "resolved-rest-claim-1")
	restCompleted1 := f.completeREST("workerA", *restFirst.Run,
		map[string]any{"outcome": "success"}, "resolved-rest-complete-1")
	const (
		restFindingOne = "11111111-1111-4111-8111-111111111111"
		restFindingTwo = "22222222-2222-4222-8222-222222222222"
	)
	restReview1 := f.reviewREST("reviewer", restTask.ID, restFirst.Run.ID,
		restCompleted1.Task.ContentRevision, "", string(domain.ReviewDecisionChangesRequested),
		"fix REST findings", []map[string]any{
			fdFinding(restFindingOne, "major", "rest.go", 1, "rest one", true),
			fdFinding(restFindingTwo, "minor", "rest.go", 2, "rest two", false),
		}, "resolved-rest-review-1")
	if restReview1.Review.ResolvedFindingIDs == nil || len(restReview1.Review.ResolvedFindingIDs) != 0 {
		t.Fatalf("first REST review resolved = %#v, want empty array",
			restReview1.Review.ResolvedFindingIDs)
	}

	restSecond, rawRestSecond := f.claimREST("workerA", &restTask.ID, "resolved-rest-claim-2")
	if !restSecond.Claimed || restSecond.Run == nil || restSecond.Continuation == nil ||
		restSecond.Continuation.ReviewID != restReview1.Review.ID {
		t.Fatalf("REST continuation claim failed: %s", rawRestSecond)
	}
	restCompleted2 := f.completeREST("workerA", *restSecond.Run,
		map[string]any{"outcome": "success"}, "resolved-rest-complete-2")
	restApprovedRaw := f.httpOK("workerA", http.MethodPost,
		fmt.Sprintf("/v1/tasks/%s/review", restTask.ID), map[string]any{
			"run_id":               string(restSecond.Run.ID),
			"task_revision":        restCompleted2.Task.ContentRevision,
			"decision":             string(domain.ReviewDecisionApproved),
			"summary":              "REST findings resolved",
			"findings":             []map[string]any{},
			"resolved_finding_ids": []string{restFindingOne},
			"request_key":          "resolved-rest-review-2",
		})
	var restApproved commands.ReviewResult
	fdDecode(t, restApprovedRaw, &restApproved)
	if len(restApproved.Review.ResolvedFindingIDs) != 1 ||
		restApproved.Review.ResolvedFindingIDs[0] != domain.ReviewFindingID(restFindingOne) {
		t.Fatalf("REST approved resolved = %v, want [%s]",
			restApproved.Review.ResolvedFindingIDs, restFindingOne)
	}
	if restApproved.Review.TaskRevision != restCompleted2.Task.ContentRevision ||
		restApproved.Review.ContentRevision != restCompleted2.Task.ContentRevision {
		t.Fatalf("REST approved review task_revision/content = %d/%d, want %d",
			restApproved.Review.TaskRevision, restApproved.Review.ContentRevision,
			restCompleted2.Task.ContentRevision)
	}
	if restApproved.Task.ContentRevision != 1 || restApproved.Task.Revision != 7 {
		t.Fatalf("REST approved task revision/content = %d/%d, want 7/1",
			restApproved.Task.Revision, restApproved.Task.ContentRevision)
	}

	restDetail := f.taskREST("workerA", restTask.ID)
	restDetailMCP := f.taskMCP("workerA", restTask.ID)
	for name, detail := range map[string]fdTaskDetail{"REST": restDetail, "MCP read": restDetailMCP} {
		if detail.LastReview == nil || detail.LastReview.ID != restApproved.Review.ID {
			t.Fatalf("%s last_review = %+v, want %s", name, detail.LastReview, restApproved.Review.ID)
		}
		if len(detail.LastReview.ResolvedFindingIDs) != 1 ||
			detail.LastReview.ResolvedFindingIDs[0] != domain.ReviewFindingID(restFindingOne) {
			t.Fatalf("%s last_review resolved = %v, want [%s]",
				name, detail.LastReview.ResolvedFindingIDs, restFindingOne)
		}
		if len(detail.Reviews) != 2 || detail.Reviews[0].ID != restApproved.Review.ID ||
			detail.Reviews[1].ID != restReview1.Review.ID {
			t.Fatalf("%s review history = %+v", name, detail.Reviews)
		}
		if detail.Reviews[1].ResolvedFindingIDs == nil ||
			len(detail.Reviews[1].ResolvedFindingIDs) != 0 {
			t.Fatalf("%s old review resolved = %#v, want empty array",
				name, detail.Reviews[1].ResolvedFindingIDs)
		}
	}
	restGetRaw := string(f.httpOK("workerA", http.MethodGet, "/v1/tasks/"+string(restTask.ID), nil))
	if !strings.Contains(restGetRaw, `"resolved_finding_ids":["`+restFindingOne+`"]`) ||
		!strings.Contains(restGetRaw, `"resolved_finding_ids":[]`) {
		t.Fatalf("task_get JSON misses resolved_finding_ids arrays: %s", restGetRaw)
	}

	// MCP chain, including rejection of an unknown resolved finding id.
	mcpTask := f.createTask("workerA", map[string]any{
		"title":         "resolved MCP",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	mcpFirst, _ := f.claimMCP("workerA", &mcpTask.ID, "resolved-mcp-claim-1")
	mcpCompleted1 := f.completeREST("workerA", *mcpFirst.Run,
		map[string]any{"outcome": "success"}, "resolved-mcp-complete-1")
	const (
		mcpFindingOne = "33333333-3333-4333-8333-333333333333"
		mcpFindingTwo = "44444444-4444-4444-8444-444444444444"
	)
	mcpReview1 := f.reviewMCP("reviewer", mcpTask.ID, mcpFirst.Run.ID,
		mcpCompleted1.Task.ContentRevision, "", string(domain.ReviewDecisionChangesRequested),
		"fix MCP findings", []map[string]any{
			fdFinding(mcpFindingOne, "major", "mcp.go", 3, "mcp one", true),
			fdFinding(mcpFindingTwo, "minor", "mcp.go", 4, "mcp two", false),
		}, "resolved-mcp-review-1")
	if mcpReview1.Review.ResolvedFindingIDs == nil || len(mcpReview1.Review.ResolvedFindingIDs) != 0 {
		t.Fatalf("first MCP review resolved = %#v, want empty array",
			mcpReview1.Review.ResolvedFindingIDs)
	}

	mcpSecond, rawMCPSecond := f.claimMCP("workerA", &mcpTask.ID, "resolved-mcp-claim-2")
	if !mcpSecond.Claimed || mcpSecond.Run == nil || mcpSecond.Continuation == nil ||
		mcpSecond.Continuation.ReviewID != mcpReview1.Review.ID {
		t.Fatalf("MCP continuation claim failed: %s", rawMCPSecond)
	}
	mcpCompleted2 := f.completeREST("workerA", *mcpSecond.Run,
		map[string]any{"outcome": "success"}, "resolved-mcp-complete-2")

	reviewsBefore := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, mcpTask.ID)
	f.mcpError("reviewer", "task_review", map[string]any{
		"task_id":              string(mcpTask.ID),
		"run_id":               string(mcpSecond.Run.ID),
		"task_revision":        mcpCompleted2.Task.ContentRevision,
		"decision":             string(domain.ReviewDecisionApproved),
		"summary":              "unknown resolved id",
		"findings":             []map[string]any{},
		"resolved_finding_ids": []string{"55555555-5555-4555-8555-555555555555"},
		"request_key":          "resolved-mcp-review-bad",
	}, string(domain.CodeInvalidRequest))
	if reviews := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, mcpTask.ID); reviews != reviewsBefore {
		t.Fatalf("unknown resolved id created a review: %d -> %d", reviewsBefore, reviews)
	}

	mcpApprovedRaw := f.mcpOK("reviewer", "task_review", map[string]any{
		"task_id":              string(mcpTask.ID),
		"run_id":               string(mcpSecond.Run.ID),
		"task_revision":        mcpCompleted2.Task.ContentRevision,
		"decision":             string(domain.ReviewDecisionApproved),
		"summary":              "MCP findings resolved",
		"findings":             []map[string]any{},
		"resolved_finding_ids": []string{mcpFindingTwo},
		"request_key":          "resolved-mcp-review-2",
	})
	var mcpApproved commands.ReviewResult
	fdDecode(t, []byte(mcpApprovedRaw), &mcpApproved)
	if len(mcpApproved.Review.ResolvedFindingIDs) != 1 ||
		mcpApproved.Review.ResolvedFindingIDs[0] != domain.ReviewFindingID(mcpFindingTwo) {
		t.Fatalf("MCP approved resolved = %v, want [%s]",
			mcpApproved.Review.ResolvedFindingIDs, mcpFindingTwo)
	}
	if mcpApproved.Task.Status != domain.TaskStatusDone ||
		mcpApproved.Task.ContentRevision != 1 || mcpApproved.Task.Revision != 7 {
		t.Fatalf("MCP approved task status/revision/content = %q/%d/%d, want done/7/1",
			mcpApproved.Task.Status, mcpApproved.Task.Revision, mcpApproved.Task.ContentRevision)
	}

	mcpDetail := f.taskMCP("workerA", mcpTask.ID)
	mcpDetailREST := f.taskREST("workerA", mcpTask.ID)
	for name, detail := range map[string]fdTaskDetail{"MCP": mcpDetail, "REST read": mcpDetailREST} {
		if detail.LastReview == nil || detail.LastReview.ID != mcpApproved.Review.ID {
			t.Fatalf("%s last_review = %+v, want %s", name, detail.LastReview, mcpApproved.Review.ID)
		}
		if len(detail.LastReview.ResolvedFindingIDs) != 1 ||
			detail.LastReview.ResolvedFindingIDs[0] != domain.ReviewFindingID(mcpFindingTwo) {
			t.Fatalf("%s last_review resolved = %v, want [%s]",
				name, detail.LastReview.ResolvedFindingIDs, mcpFindingTwo)
		}
		if len(detail.Reviews) != 2 || detail.Reviews[1].ID != mcpReview1.Review.ID ||
			detail.Reviews[1].ResolvedFindingIDs == nil ||
			len(detail.Reviews[1].ResolvedFindingIDs) != 0 {
			t.Fatalf("%s review history = %+v", name, detail.Reviews)
		}
	}
	if !reflect.DeepEqual(mcpDetail.LastReview, mcpDetailREST.LastReview) {
		t.Fatalf("resolved last_review parity mismatch: MCP=%+v REST=%+v",
			mcpDetail.LastReview, mcpDetailREST.LastReview)
	}
}
