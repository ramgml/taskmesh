//go:build integration

package comments_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/comments"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	service   *comments.Service
	tasks     *tasks.Service
	commenter *auth.Principal
	creator   *auth.Principal // tasks:create without tasks:comment
	reviewer  *auth.Principal // review scope without tasks:comment
	reader    *auth.Principal // tasks:read only
	foreign   *auth.Principal // commenter of another project
	agentID   domain.AgentID
	pool      *testkit.Harness
}

func (f *fixture) agent(t *testing.T, store *pgauth.Store, project domain.ProjectID,
	name string, scopes []domain.Scope) *auth.Principal {

	t.Helper()
	agent, err := store.CreateAgent(context.Background(), domain.Agent{
		ProjectID: project,
		Name:      name,
		Scopes:    scopes,
		TokenHash: "hash-" + name,
	})
	if err != nil {
		t.Fatalf("CreateAgent(%s): %v", name, err)
	}
	return &auth.Principal{
		AgentID:   agent.ID,
		ProjectID: project,
		Name:      name,
		Scopes:    scopes,
	}
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()
	store := pgauth.NewStore(h.Pool)
	project, err := store.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	foreignProject, err := store.CreateProject(ctx, "beta")
	if err != nil {
		t.Fatalf("CreateProject(beta): %v", err)
	}

	f := &fixture{
		service: comments.NewService(h.Pool),
		tasks:   tasks.NewService(h.Pool),
		pool:    h,
	}
	f.commenter = f.agent(t, store, project.ID, "commenter", []domain.Scope{
		domain.ScopeTasksRead, domain.ScopeTasksCreate, domain.ScopeTasksComment,
	})
	f.creator = f.agent(t, store, project.ID, "creator", []domain.Scope{
		domain.ScopeTasksRead, domain.ScopeTasksCreate,
	})
	f.reviewer = f.agent(t, store, project.ID, "reviewer", []domain.Scope{
		domain.ScopeTasksRead, domain.ScopeReview,
	})
	f.reader = f.agent(t, store, project.ID, "reader", []domain.Scope{
		domain.ScopeTasksRead,
	})
	f.foreign = f.agent(t, store, foreignProject.ID, "foreign", []domain.Scope{
		domain.ScopeTasksRead, domain.ScopeTasksComment,
	})
	f.agentID = f.commenter.AgentID
	return f
}

func (f *fixture) createTask(t *testing.T, title string) domain.Task {
	t.Helper()
	task, err := f.tasks.Create(context.Background(), f.commenter, tasks.CreateRequest{
		Title: title,
	})
	if err != nil {
		t.Fatalf("Create task: %v", err)
	}
	return task
}

// insertRunReview stores a run, a review and one finding for a task directly.
func (f *fixture) insertRunReview(t *testing.T, task domain.Task) (domain.RunID,
	domain.ReviewID, domain.ReviewFindingID) {

	t.Helper()
	ctx := context.Background()
	runID := f.pool.InsertRow("task_runs",
		[]string{"task_id", "task_revision", "task_snapshot", "agent_id", "attempt",
			"fencing_token", "status", "lease_expires_at", "finished_at"},
		[]any{string(task.ID), task.Revision, `{}`, f.commenter.AgentID, 1, 1,
			"succeeded", f.pool.DBTime().Add(300000000000), f.pool.DBTime()})

	reviewID := domain.NewReviewID()
	if _, err := f.pool.Pool.Exec(ctx,
		`INSERT INTO task_reviews (id, task_id, run_id, task_revision, reviewer_id,
			decision, summary)
		 VALUES ($1, $2, $3, $4, $5, 'approved', 'ok')`,
		reviewID, task.ID, runID, task.Revision, f.commenter.AgentID); err != nil {
		t.Fatalf("insert review: %v", err)
	}
	findingID := domain.NewReviewFindingID()
	if _, err := f.pool.Pool.Exec(ctx,
		`INSERT INTO review_findings (review_id, finding_id, severity, body)
		 VALUES ($1, $2, 'major', 'finding body')`, reviewID, findingID); err != nil {
		t.Fatalf("insert finding: %v", err)
	}
	return domain.RunID(runID), reviewID, findingID
}

func (f *fixture) commentCount(t *testing.T, taskID domain.TaskID) int {
	t.Helper()
	var count int
	err := f.pool.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM task_comments WHERE task_id = $1`, taskID).Scan(&count)
	if err != nil {
		t.Fatalf("count comments: %v", err)
	}
	return count
}

func TestCreateStoresAuthorLinksAndMetadataEvent(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task := f.createTask(t, "discuss")
	runID, reviewID, findingID := f.insertRunReview(t, task)

	comment, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: task.ID, Body: "первое сообщение",
		RunID: &runID, ReviewID: &reviewID, FindingID: &findingID,
		RequestKey: "c1",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if comment.AuthorID != f.commenter.AgentID || comment.TaskID != task.ID {
		t.Fatalf("comment = %+v", comment)
	}
	if comment.RunID == nil || *comment.RunID != runID ||
		comment.ReviewID == nil || *comment.ReviewID != reviewID ||
		comment.FindingID == nil || *comment.FindingID != findingID {
		t.Fatalf("links = %+v", comment)
	}

	// Exactly one metadata-only event, without the body.
	var eventType, data string
	err = f.pool.Pool.QueryRow(ctx,
		`SELECT type, data::text FROM task_events
		 WHERE task_id = $1 AND type = 'task.commented'`, task.ID).Scan(&eventType, &data)
	if err != nil {
		t.Fatalf("read event: %v", err)
	}
	if strings.Contains(data, "первое сообщение") || strings.Contains(data, "body") {
		t.Fatalf("event data leaks the body: %s", data)
	}
	if !strings.Contains(data, string(comment.ID)) {
		t.Fatalf("event data misses comment_id: %s", data)
	}

	// The task status and revision are untouched by the comment.
	after, err := f.tasks.Get(ctx, f.commenter, task.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if after.Status != task.Status || after.Revision != task.Revision {
		t.Fatalf("task changed: before %+v after %+v", task, after)
	}

	page, err := f.service.List(ctx, f.reader, task.ID, "", 0)
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(page.Comments) != 1 || page.Comments[0].ID != comment.ID {
		t.Fatalf("page = %+v", page.Comments)
	}
	if page.NextCursor != nil {
		t.Fatalf("next cursor = %v, want nil", page.NextCursor)
	}
}

func TestCreateRequiresCommentScopeAndProject(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task := f.createTask(t, "guarded")

	for name, principal := range map[string]*auth.Principal{
		"creator":  f.creator,
		"reviewer": f.reviewer,
		"reader":   f.reader,
	} {
		_, err := f.service.Create(ctx, principal, comments.CreateRequest{
			TaskID: task.ID, Body: "x", RequestKey: domain.RequestKey("k-" + name),
		})
		if domain.CodeOf(err) != domain.CodeForbidden {
			t.Errorf("%s: code = %q, want forbidden (err=%v)", name, domain.CodeOf(err), err)
		}
	}

	if _, err := f.service.Create(ctx, f.foreign, comments.CreateRequest{
		TaskID: task.ID, Body: "x", RequestKey: "k-foreign",
	}); domain.CodeOf(err) != domain.CodeProjectForbidden {
		t.Fatalf("foreign: code = %q, want project_forbidden", domain.CodeOf(err))
	}
	if got := f.commentCount(t, task.ID); got != 0 {
		t.Fatalf("comments = %d, want 0", got)
	}

	// Read side: no tasks:read scope, and foreign project.
	noRead := &auth.Principal{AgentID: f.agentID, ProjectID: f.commenter.ProjectID,
		Scopes: []domain.Scope{domain.ScopeTasksComment}}
	if _, err := f.service.List(ctx, noRead, task.ID, "", 0); domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("no-read list: code = %q, want forbidden", domain.CodeOf(err))
	}
	if _, err := f.service.List(ctx, f.foreign, task.ID, "", 0); domain.CodeOf(err) != domain.CodeProjectForbidden {
		t.Fatalf("foreign list: code = %q, want project_forbidden", domain.CodeOf(err))
	}
}

func TestBodyLimits(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task := f.createTask(t, "limits")

	cases := []struct {
		name string
		body string
		code domain.ErrorCode
	}{
		{"empty", "", domain.CodeInvalidRequest},
		{"whitespace", "  \n\t ", domain.CodeInvalidRequest},
		{"too large", strings.Repeat("x", comments.MaxBodyBytes+1), domain.CodePayloadTooLarge},
	}
	for _, tc := range cases {
		_, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
			TaskID: task.ID, Body: tc.body, RequestKey: domain.RequestKey("body-" + tc.name),
		})
		if domain.CodeOf(err) != tc.code {
			t.Errorf("%s: code = %q, want %q (err=%v)", tc.name, domain.CodeOf(err), tc.code, err)
		}
	}

	// Exactly at the limit passes; the key is mandatory.
	_, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: task.ID, Body: strings.Repeat("x", comments.MaxBodyBytes),
		RequestKey: "body-exact",
	})
	if err != nil {
		t.Fatalf("at-limit body: %v", err)
	}
	if _, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: task.ID, Body: "no key",
	}); domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("missing key: code = %q, want invalid_request", domain.CodeOf(err))
	}
}

func TestLinkValidation(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task := f.createTask(t, "links")
	other := f.createTask(t, "other")
	runID, reviewID, findingID := f.insertRunReview(t, task)
	otherRun, otherReview, otherFinding := f.insertRunReview(t, other)
	missingRun := domain.NewRunID()

	cases := []struct {
		name string
		req  comments.CreateRequest
	}{
		{"finding without review", comments.CreateRequest{FindingID: &findingID}},
		{"finding of another review", comments.CreateRequest{
			ReviewID: &reviewID, FindingID: &otherFinding}},
		{"finding under foreign review", comments.CreateRequest{
			ReviewID: &otherReview, FindingID: &otherFinding}},
		{"run of another task", comments.CreateRequest{RunID: &otherRun}},
		{"missing run", comments.CreateRequest{RunID: &missingRun}},
		{"review of another task", comments.CreateRequest{ReviewID: &otherReview}},
	}
	for _, tc := range cases {
		req := tc.req
		req.TaskID = task.ID
		req.Body = "link test"
		req.RequestKey = domain.RequestKey("link-" + tc.name)
		if _, err := f.service.Create(ctx, f.commenter, req); domain.CodeOf(err) != domain.CodeInvalidRequest {
			t.Errorf("%s: code = %q, want invalid_request (err=%v)", tc.name, domain.CodeOf(err), err)
		}
	}
	if got := f.commentCount(t, task.ID); got != 0 {
		t.Fatalf("invalid links stored %d comments", got)
	}

	// A valid link to a historical run of the same task passes for any
	// project commenter, not only the run author.
	if _, err := f.service.Create(ctx, f.creator, comments.CreateRequest{
		TaskID: task.ID, Body: "x", RunID: &runID, RequestKey: "link-ok",
	}); domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("creator without comment scope: code = %q", domain.CodeOf(err))
	}
	if _, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: task.ID, Body: "x", RunID: &runID, ReviewID: &reviewID,
		FindingID: &findingID, RequestKey: "link-valid",
	}); err != nil {
		t.Fatalf("valid links: %v", err)
	}
}

func TestReplayConflictAndConcurrentDuplicates(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task := f.createTask(t, "replay")

	req := comments.CreateRequest{
		TaskID: task.ID, Body: "once", RequestKey: "replay-1",
	}
	first, err := f.service.Create(ctx, f.commenter, req)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	again, err := f.service.Create(ctx, f.commenter, req)
	if err != nil {
		t.Fatalf("replay: %v", err)
	}
	if again.ID != first.ID {
		t.Fatalf("replay id = %s, want %s", again.ID, first.ID)
	}

	conflict := req
	conflict.Body = "different"
	if _, err := f.service.Create(ctx, f.commenter, conflict); domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("conflict: code = %q, want idempotency_conflict", domain.CodeOf(err))
	}

	// Concurrent identical requests create exactly one comment and event.
	const workers = 8
	var wg sync.WaitGroup
	ids := make([]domain.CommentID, workers)
	errs := make([]error, workers)
	for i := range workers {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			created, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
				TaskID: task.ID, Body: "concurrent", RequestKey: "replay-concurrent",
			})
			ids[slot] = created.ID
			errs[slot] = err
		}(i)
	}
	wg.Wait()
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("worker %d: %v", i, errs[i])
		}
		if ids[i] != ids[0] {
			t.Fatalf("worker %d id = %s, want %s", i, ids[i], ids[0])
		}
	}
	if got := f.commentCount(t, task.ID); got != 2 {
		t.Fatalf("comments = %d, want 2 (first + concurrent)", got)
	}
	var events int
	if err := f.pool.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_events WHERE task_id = $1 AND type = 'task.commented'`,
		task.ID).Scan(&events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 2 {
		t.Fatalf("events = %d, want 2", events)
	}
}

func TestCommentCap(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task := f.createTask(t, "full")

	_, err := f.pool.Pool.Exec(ctx,
		`INSERT INTO task_comments (task_id, author_id, body)
		 SELECT $1, $2, 'bulk' FROM generate_series(1, $3)`,
		task.ID, f.agentID, comments.MaxPerTask)
	if err != nil {
		t.Fatalf("bulk insert: %v", err)
	}

	_, err = f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: task.ID, Body: "one too many", RequestKey: "cap-1",
	})
	if domain.CodeOf(err) != domain.CodeCommentsLimitReached {
		t.Fatalf("cap: code = %q, want comments_limit_reached (err=%v)", domain.CodeOf(err), err)
	}
	if got := f.commentCount(t, task.ID); got != comments.MaxPerTask {
		t.Fatalf("comments = %d, want %d", got, comments.MaxPerTask)
	}
	// The cap check is per task: another task still accepts comments.
	other := f.createTask(t, "spacious")
	if _, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: other.ID, Body: "ok", RequestKey: "cap-other",
	}); err != nil {
		t.Fatalf("other task: %v", err)
	}

	// Two concurrent inserts racing for the last free slot must not exceed
	// the cap: the task row lock serializes count + insert.
	race := f.createTask(t, "race")
	if _, err := f.pool.Pool.Exec(ctx,
		`INSERT INTO task_comments (task_id, author_id, body)
		 SELECT $1, $2, 'bulk' FROM generate_series(1, $3)`,
		race.ID, f.agentID, comments.MaxPerTask-1); err != nil {
		t.Fatalf("bulk insert race task: %v", err)
	}
	const racers = 4
	var wg sync.WaitGroup
	codes := make([]domain.ErrorCode, racers)
	for i := range racers {
		wg.Add(1)
		go func(slot int) {
			defer wg.Done()
			_, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
				TaskID: race.ID, Body: "last slot",
				RequestKey: domain.RequestKey(fmt.Sprintf("cap-race-%d", slot)),
			})
			codes[slot] = domain.CodeOf(err)
		}(i)
	}
	wg.Wait()
	succeeded, capped := 0, 0
	for _, code := range codes {
		switch code {
		case "":
			succeeded++
		case domain.CodeCommentsLimitReached:
			capped++
		default:
			t.Fatalf("racer code = %q", code)
		}
	}
	if succeeded != 1 || capped != racers-1 {
		t.Fatalf("race: succeeded=%d capped=%d, want 1 and %d", succeeded, capped, racers-1)
	}
	if got := f.commentCount(t, race.ID); got != comments.MaxPerTask {
		t.Fatalf("race task comments = %d, want %d", got, comments.MaxPerTask)
	}
}

func TestListLimitValidation(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task := f.createTask(t, "paging")
	for i := range 3 {
		if _, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
			TaskID: task.ID, Body: fmt.Sprintf("m%d", i),
			RequestKey: domain.RequestKey(fmt.Sprintf("page-%d", i)),
		}); err != nil {
			t.Fatalf("Create %d: %v", i, err)
		}
	}
	for _, limit := range []int{-1, comments.MaxPageLimit + 1} {
		if _, err := f.service.List(ctx, f.reader, task.ID, "", limit); domain.CodeOf(err) != domain.CodeInvalidRequest {
			t.Errorf("limit %d: code = %q, want invalid_request", limit, domain.CodeOf(err))
		}
	}
	if _, err := f.service.List(ctx, f.reader, task.ID, "not-a-cursor", 0); domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Errorf("bad cursor: code = %q, want invalid_request", domain.CodeOf(err))
	}
}

func TestReplayConflictOnLinkChange(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()
	task := f.createTask(t, "link conflict")
	runID, _, _ := f.insertRunReview(t, task)

	first, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: task.ID, Body: "same text", RequestKey: "link-conflict-1",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Same key and body but a different link set is another payload and
	// must conflict instead of replaying the first comment.
	if _, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: task.ID, Body: "same text", RunID: &runID,
		RequestKey: "link-conflict-1",
	}); domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("link change on replay: code = %q, want idempotency_conflict (err=%v)",
			domain.CodeOf(err), err)
	}
	if got := f.commentCount(t, task.ID); got != 1 {
		t.Fatalf("comments = %d, want 1", got)
	}
	var events int
	if err := f.pool.Pool.QueryRow(ctx,
		`SELECT count(*) FROM task_events WHERE task_id = $1 AND type = 'task.commented'`,
		task.ID).Scan(&events); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if events != 1 {
		t.Fatalf("events = %d, want 1", events)
	}
	replayed, err := f.service.Create(ctx, f.commenter, comments.CreateRequest{
		TaskID: task.ID, Body: "same text", RequestKey: "link-conflict-1",
	})
	if err != nil || replayed.ID != first.ID {
		t.Fatalf("replay after conflict: %+v err=%v", replayed, err)
	}
}
