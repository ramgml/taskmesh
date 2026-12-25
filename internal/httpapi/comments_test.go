//go:build integration

package httpapi_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
)

// doAs sends a request with an explicit bearer token.
func (f *fixture) doAs(t *testing.T, token, method, path string, body any) (int, []byte) {
	t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, f.server.URL+path, reader)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("send request: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	return response.StatusCode, data
}

// agentToken registers an agent of the fixture project and returns its token
// and id.
func (f *fixture) agentToken(t *testing.T, name string, scopes ...domain.Scope) (string, domain.AgentID) {
	t.Helper()
	raw, hash, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	agent, err := pgauth.NewStore(f.harness.Pool).CreateAgent(context.Background(), domain.Agent{
		ProjectID: f.principal.ProjectID,
		Name:      name,
		Scopes:    scopes,
		TokenHash: hash,
	})
	if err != nil {
		t.Fatalf("CreateAgent(%s): %v", name, err)
	}
	return raw, agent.ID
}

func errorCode(t *testing.T, data []byte) string {
	t.Helper()
	var decoded struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatalf("decode error response %q: %v", data, err)
	}
	return decoded.Code
}

func TestCommentLifecycleOverREST(t *testing.T) {
	f := newFixture(t)

	status, data := f.do(t, "POST", "/v1/tasks", map[string]any{"title": "chat"})
	if status != http.StatusCreated {
		t.Fatalf("create task: status = %d body = %s", status, data)
	}
	var task domain.Task
	decode(t, data, &task)

	// Create returns 201 with the server author.
	status, data = f.do(t, "POST", fmt.Sprintf("/v1/tasks/%s/comments", task.ID), map[string]any{
		"body": "первый вопрос", "request_key": "rest-1",
	})
	if status != http.StatusCreated {
		t.Fatalf("create comment: status = %d body = %s", status, data)
	}
	var created struct {
		Comment domain.TaskComment `json:"comment"`
	}
	decode(t, data, &created)
	// The token identity («http» agent) is the author; it is also the
	// creator of the task made with the same token.
	if created.Comment.AuthorID != task.CreatedBy {
		t.Fatalf("author = %s, want token identity %s", created.Comment.AuthorID, task.CreatedBy)
	}

	// Replay with the same key and payload returns the same comment;
	// another payload with the same key conflicts.
	status, data = f.do(t, "POST", fmt.Sprintf("/v1/tasks/%s/comments", task.ID), map[string]any{
		"body": "первый вопрос", "request_key": "rest-1",
	})
	if status != http.StatusCreated {
		t.Fatalf("replay: status = %d body = %s", status, data)
	}
	var replayed struct {
		Comment domain.TaskComment `json:"comment"`
	}
	decode(t, data, &replayed)
	if replayed.Comment.ID != created.Comment.ID {
		t.Fatalf("replay id = %s, want %s", replayed.Comment.ID, created.Comment.ID)
	}

	// The replay survives an API restart over the same database.
	f.start(t)
	status, data = f.do(t, "POST", fmt.Sprintf("/v1/tasks/%s/comments", task.ID), map[string]any{
		"body": "первый вопрос", "request_key": "rest-1",
	})
	if status != http.StatusCreated {
		t.Fatalf("replay after restart: status = %d body = %s", status, data)
	}
	decode(t, data, &replayed)
	if replayed.Comment.ID != created.Comment.ID {
		t.Fatalf("replay after restart id = %s, want %s", replayed.Comment.ID, created.Comment.ID)
	}
	status, data = f.do(t, "POST", fmt.Sprintf("/v1/tasks/%s/comments", task.ID), map[string]any{
		"body": "другой", "request_key": "rest-1",
	})
	if status != http.StatusConflict || errorCode(t, data) != "idempotency_conflict" {
		t.Fatalf("conflict: status = %d body = %s", status, data)
	}

	// Server-set fields are rejected, not ignored.
	for _, field := range []string{"author_id", "id", "created_at"} {
		body := map[string]any{"body": "spoof", "request_key": "spoof-" + field}
		body[field] = "00000000-0000-0000-0000-000000000001"
		status, data = f.do(t, "POST", fmt.Sprintf("/v1/tasks/%s/comments", task.ID), body)
		if status != http.StatusBadRequest || errorCode(t, data) != "invalid_request" {
			t.Fatalf("spoof %s: status = %d body = %s", field, status, data)
		}
	}

	// Standalone list and task_get preview agree.
	status, data = f.do(t, "GET", fmt.Sprintf("/v1/tasks/%s/comments", task.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("list: status = %d body = %s", status, data)
	}
	var list struct {
		Comments   []domain.TaskComment `json:"comments"`
		NextCursor *string              `json:"next_cursor"`
	}
	decode(t, data, &list)
	if len(list.Comments) != 1 || list.Comments[0].ID != created.Comment.ID || list.NextCursor != nil {
		t.Fatalf("list = %+v", list)
	}

	status, data = f.do(t, "GET", fmt.Sprintf("/v1/tasks/%s", task.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("get task: status = %d body = %s", status, data)
	}
	var preview struct {
		Comments           []domain.TaskComment `json:"comments"`
		CommentsNextCursor *string              `json:"comments_next_cursor"`
	}
	decode(t, data, &preview)
	if len(preview.Comments) != 1 || preview.Comments[0].Body != "первый вопрос" {
		t.Fatalf("preview = %+v", preview.Comments)
	}

	// comments_limit=0 suppresses the preview.
	status, data = f.do(t, "GET", fmt.Sprintf("/v1/tasks/%s?comments_limit=0", task.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("suppressed get: status = %d body = %s", status, data)
	}
	decode(t, data, &preview)
	if len(preview.Comments) != 0 || preview.CommentsNextCursor != nil {
		t.Fatalf("suppressed preview = %+v cursor=%v", preview.Comments, preview.CommentsNextCursor)
	}

	// An invalid preview limit is rejected without leaking comments.
	status, data = f.do(t, "GET", fmt.Sprintf("/v1/tasks/%s?comments_limit=101", task.ID), nil)
	if status != http.StatusBadRequest || errorCode(t, data) != "invalid_request" {
		t.Fatalf("bad limit: status = %d body = %s", status, data)
	}
}

func TestCommentAuthorizationOverREST(t *testing.T) {
	f := newFixture(t)

	status, data := f.do(t, "POST", "/v1/tasks", map[string]any{"title": "guarded chat"})
	if status != http.StatusCreated {
		t.Fatalf("create task: status = %d body = %s", status, data)
	}
	var task domain.Task
	decode(t, data, &task)

	readerToken, _ := f.agentToken(t, "reader-only", domain.ScopeTasksRead)
	creatorToken, _ := f.agentToken(t, "creator-only",
		domain.ScopeTasksRead, domain.ScopeTasksCreate)

	// tasks:create alone does not grant comment write.
	status, data = f.doAs(t, creatorToken, "POST",
		fmt.Sprintf("/v1/tasks/%s/comments", task.ID),
		map[string]any{"body": "x", "request_key": "nope-1"})
	if status != http.StatusForbidden {
		t.Fatalf("creator comment: status = %d body = %s", status, data)
	}

	// A real comment exists; the reader can read it, a write-only identity
	// cannot read it back.
	status, data = f.do(t, "POST", fmt.Sprintf("/v1/tasks/%s/comments", task.ID), map[string]any{
		"body": "secret body", "request_key": "auth-1",
	})
	if status != http.StatusCreated {
		t.Fatalf("create comment: status = %d body = %s", status, data)
	}

	status, data = f.doAs(t, readerToken, "GET",
		fmt.Sprintf("/v1/tasks/%s/comments", task.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("reader list: status = %d body = %s", status, data)
	}

	writeOnlyToken, _ := f.agentToken(t, "writer-only", domain.ScopeTasksComment)
	status, data = f.doAs(t, writeOnlyToken, "GET",
		fmt.Sprintf("/v1/tasks/%s/comments", task.ID), nil)
	if status != http.StatusForbidden {
		t.Fatalf("writer-only list: status = %d body = %s", status, data)
	}
	status, data = f.doAs(t, writeOnlyToken, "GET",
		fmt.Sprintf("/v1/tasks/%s", task.ID), nil)
	if status != http.StatusForbidden {
		t.Fatalf("writer-only task_get: status = %d body = %s", status, data)
	}
}
