//go:build integration

package mcpserver_test

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/httpapi"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
)

func callCommentTool(t *testing.T, f *fixture, name string, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	result, err := f.session.CallTool(context.Background(), &mcp.CallToolParams{
		Name: name, Arguments: args,
	})
	if err != nil {
		t.Fatalf("CallTool(%s): %v", name, err)
	}
	return result
}

func decodeComment(t *testing.T, result *mcp.CallToolResult) domain.TaskComment {
	t.Helper()
	if result.IsError {
		t.Fatalf("tool failed: %s", textOf(result))
	}
	var decoded struct {
		Comment domain.TaskComment `json:"comment"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &decoded); err != nil {
		t.Fatalf("decode comment: %v (%s)", err, textOf(result))
	}
	return decoded.Comment
}

func TestCommentToolsAndCrossTransportReplay(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	// A task created over MCP.
	createdResult := callCommentTool(t, f, "task_create", map[string]any{
		"title": "mcp chat",
	})
	if createdResult.IsError {
		t.Fatalf("task_create failed: %s", textOf(createdResult))
	}
	var task domain.Task
	if err := json.Unmarshal([]byte(textOf(createdResult)), &task); err != nil {
		t.Fatalf("decode task: %v", err)
	}

	// Create over MCP, read back over the MCP list tool.
	comment := decodeComment(t, callCommentTool(t, f, "task_comment_create", map[string]any{
		"task_id": string(task.ID), "body": "from mcp", "request_key": "mcp-1",
	}))
	if comment.TaskID != task.ID || comment.Body != "from mcp" {
		t.Fatalf("comment = %+v", comment)
	}

	listResult := callCommentTool(t, f, "task_comments_list", map[string]any{
		"task_id": string(task.ID),
	})
	if listResult.IsError {
		t.Fatalf("task_comments_list failed: %s", textOf(listResult))
	}
	var list struct {
		Comments   []domain.TaskComment `json:"comments"`
		NextCursor *string              `json:"next_cursor"`
	}
	if err := json.Unmarshal([]byte(textOf(listResult)), &list); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(list.Comments) != 1 || list.Comments[0].ID != comment.ID {
		t.Fatalf("list = %+v", list.Comments)
	}

	// task_get carries the same preview; comments_limit=0 suppresses it.
	getResult := callCommentTool(t, f, "task_get", map[string]any{
		"task_id": string(task.ID),
	})
	if getResult.IsError {
		t.Fatalf("task_get failed: %s", textOf(getResult))
	}
	var preview struct {
		Comments           []domain.TaskComment `json:"comments"`
		CommentsNextCursor *string              `json:"comments_next_cursor"`
	}
	if err := json.Unmarshal([]byte(textOf(getResult)), &preview); err != nil {
		t.Fatalf("decode task_get: %v", err)
	}
	if len(preview.Comments) != 1 || preview.Comments[0].ID != comment.ID {
		t.Fatalf("task_get preview = %+v", preview.Comments)
	}
	getResult = callCommentTool(t, f, "task_get", map[string]any{
		"task_id": string(task.ID), "comments_limit": 0,
	})
	if err := json.Unmarshal([]byte(textOf(getResult)), &preview); err != nil {
		t.Fatalf("decode suppressed task_get: %v", err)
	}
	if len(preview.Comments) != 0 || preview.CommentsNextCursor != nil {
		t.Fatalf("suppressed preview = %+v cursor=%v", preview.Comments, preview.CommentsNextCursor)
	}

	// Server-set author fields are rejected over MCP too.
	spoof := callCommentTool(t, f, "task_comment_create", map[string]any{
		"task_id": string(task.ID), "body": "spoof", "request_key": "mcp-spoof",
		"author_id": string(comment.AuthorID),
	})
	if !spoof.IsError {
		t.Fatal("author_id argument must be rejected")
	}

	// Cross-transport replay: the same key and payload over REST returns
	// the comment created over MCP, without a second row.
	rest := httptest.NewServer(httpapi.New(httpapi.Dependencies{
		Tasks:       f.deps.Tasks,
		Claims:      f.deps.Claims,
		Runs:        f.deps.Runs,
		Commands:    f.deps.Commands,
		Comments:    f.deps.Comments,
		Artifacts:   f.deps.Artifacts,
		Auth:        f.deps.Auth,
		Health:      app.NewHealthHandler(f.pool, 0, "test"),
		Limits:      httpapi.Limits{MaxRequestBytes: 1 << 20},
		RateLimiter: ratelimit.New(0, 0),
	}))
	defer rest.Close()

	body, err := json.Marshal(map[string]any{
		"body": "from mcp", "request_key": "mcp-1",
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	request, err := http.NewRequest(http.MethodPost,
		fmt.Sprintf("%s/v1/tasks/%s/comments", rest.URL, task.ID),
		bytes.NewReader(body))
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+f.token)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("REST replay: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("REST replay status = %d body = %s", response.StatusCode, data)
	}
	var replayed struct {
		Comment domain.TaskComment `json:"comment"`
	}
	if err := json.Unmarshal(data, &replayed); err != nil {
		t.Fatalf("decode REST replay: %v", err)
	}
	if replayed.Comment.ID != comment.ID {
		t.Fatalf("cross-transport replay id = %s, want %s", replayed.Comment.ID, comment.ID)
	}

	var count int
	if err := f.pool.QueryRow(ctx,
		`SELECT count(*) FROM task_comments WHERE task_id = $1`, task.ID).Scan(&count); err != nil {
		t.Fatalf("count comments: %v", err)
	}
	if count != 1 {
		t.Fatalf("comments = %d, want exactly 1 after cross-transport replay", count)
	}
}
