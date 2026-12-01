//go:build integration

package mcpserver_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/mcpserver"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	session *mcp.ClientSession
	token   string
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

	raw, hash, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	_, err = store.CreateAgent(ctx, domain.Agent{
		ProjectID: project.ID,
		Name:      "worker",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead, domain.ScopeTasksCreate,
			domain.ScopeTasksExecute, domain.ScopeReview,
		},
		TokenHash: hash,
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	storage, err := artifacts.NewLocalStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	authenticator := &auth.Authenticator{Store: store}
	handler := mcpserver.Handler(mcpserver.Dependencies{
		Tasks:     tasks.NewService(h.Pool),
		Claims:    claim.NewService(h.Pool),
		Runs:      runs.NewService(h.Pool),
		Commands:  commands.NewService(h.Pool),
		Artifacts: artifacts.NewService(h.Pool, storage),
		Auth:      authenticator,
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	transport := &mcp.StreamableClientTransport{
		Endpoint:   server.URL,
		HTTPClient: server.Client(),
	}
	transport.HTTPClient.Transport = authTransport{token: raw}

	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, transport, nil)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })

	return &fixture{session: session, token: raw}
}

// authTransport adds the bearer token to every request.
type authTransport struct {
	token string
}

// RoundTrip sends the request with the bearer token.
func (t authTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.Header.Set("Authorization", "Bearer "+t.token)
	return http.DefaultTransport.RoundTrip(request)
}

func TestToolsAreListed(t *testing.T) {
	f := newFixture(t)

	result, err := f.session.ListTools(context.Background(), nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}

	names := make(map[string]bool)
	for _, tool := range result.Tools {
		names[tool.Name] = true
	}
	for _, expected := range []string{
		"task_list", "task_get", "task_create", "task_claim",
		"task_heartbeat", "task_progress", "task_complete", "task_fail",
		"task_block", "task_release", "run_git_handoff_get",
	} {
		if !names[expected] {
			t.Fatalf("the tool %q must be listed", expected)
		}
	}
}

func TestTaskLifecycleOverMCP(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	result, err := f.session.CallTool(ctx, &mcp.CallToolParams{
		Name: "task_create",
		Arguments: map[string]any{
			"title": "implement the parser",
		},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if result.IsError {
		t.Fatalf("the tool failed: %s", textOf(result))
	}

	var created domain.Task
	if err := json.Unmarshal([]byte(textOf(result)), &created); err != nil {
		t.Fatalf("decode task: %v", err)
	}
	if created.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q", created.Status)
	}

	result, err = f.session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "task_claim",
		Arguments: map[string]any{"task_id": string(created.ID)},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if result.IsError {
		t.Fatalf("the tool failed: %s", textOf(result))
	}

	var claimed struct {
		Claimed bool       `json:"claimed"`
		Run     domain.Run `json:"run"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &claimed); err != nil {
		t.Fatalf("decode claim: %v", err)
	}
	if !claimed.Claimed {
		t.Fatal("the task must be claimed")
	}

	result, err = f.session.CallTool(ctx, &mcp.CallToolParams{
		Name: "task_complete",
		Arguments: map[string]any{
			"run_id":        string(claimed.Run.ID),
			"fencing_token": claimed.Run.FencingToken,
			"result":        map[string]any{"outcome": "success"},
		},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if result.IsError {
		t.Fatalf("the tool failed: %s", textOf(result))
	}
}

func TestToolErrorCarriesTheStableCode(t *testing.T) {
	f := newFixture(t)

	result, err := f.session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "task_get",
		Arguments: map[string]any{"task_id": "11111111-1111-1111-1111-111111111111"},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if !result.IsError {
		t.Fatal("the tool must fail")
	}

	var failure struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &failure); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if failure.Code != string(domain.CodeNotFound) {
		t.Fatalf("code = %q, want not_found", failure.Code)
	}
}

// textOf returns the text content of a tool result.
func textOf(result *mcp.CallToolResult) string {
	for _, content := range result.Content {
		if text, ok := content.(*mcp.TextContent); ok {
			return text.Text
		}
	}
	return ""
}
