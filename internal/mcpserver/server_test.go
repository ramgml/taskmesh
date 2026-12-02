//go:build integration

package mcpserver_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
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
	deps    mcpserver.Dependencies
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
	deps := mcpserver.Dependencies{
		Tasks:     tasks.NewService(h.Pool),
		Claims:    claim.NewService(h.Pool),
		Runs:      runs.NewService(h.Pool, runs.DefaultLimits()),
		Commands:  commands.NewService(h.Pool),
		Artifacts: artifacts.NewService(h.Pool, storage),
		Auth:      authenticator,
	}
	handler := mcpserver.Handler(deps)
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

	return &fixture{session: session, token: raw, deps: deps}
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
		Name: "task_claim",
		Arguments: map[string]any{
			"task_id":     string(created.ID),
			"request_key": "claim-1",
		},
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

func TestClaimWithoutRequestKeyIsRejected(t *testing.T) {
	f := newFixture(t)

	result, err := f.session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "task_claim",
		Arguments: map[string]any{},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if !result.IsError {
		t.Fatal("the tool must fail without a request key")
	}
	var failure struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &failure); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if failure.Code != string(domain.CodeInvalidRequest) {
		t.Fatalf("code = %q, want invalid_request", failure.Code)
	}
}

func TestTaskUpdateToolCreatesANewRevision(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	result, err := f.session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "task_create",
		Arguments: map[string]any{"title": "before"},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	var created domain.Task
	if err := json.Unmarshal([]byte(textOf(result)), &created); err != nil {
		t.Fatalf("decode task: %v", err)
	}

	result, err = f.session.CallTool(ctx, &mcp.CallToolParams{
		Name: "task_update",
		Arguments: map[string]any{
			"task_id":           string(created.ID),
			"expected_revision": created.Revision,
			"title":             "after",
			"request_key":       "update-1",
		},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if result.IsError {
		t.Fatalf("the tool failed: %s", textOf(result))
	}
	var updated domain.Task
	if err := json.Unmarshal([]byte(textOf(result)), &updated); err != nil {
		t.Fatalf("decode task: %v", err)
	}
	if updated.Title != "after" {
		t.Fatalf("title = %q", updated.Title)
	}
	if updated.Revision != created.Revision+1 {
		t.Fatalf("revision = %d, want %d", updated.Revision, created.Revision+1)
	}
}

func TestArtifactToolsRoundTrip(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	result, err := f.session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "task_create",
		Arguments: map[string]any{"title": "with artifact"},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	var created domain.Task
	if err := json.Unmarshal([]byte(textOf(result)), &created); err != nil {
		t.Fatalf("decode task: %v", err)
	}

	result, err = f.session.CallTool(ctx, &mcp.CallToolParams{
		Name: "task_claim",
		Arguments: map[string]any{
			"task_id": string(created.ID), "request_key": "claim-1",
		},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	var claimed struct {
		Run domain.Run `json:"run"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &claimed); err != nil {
		t.Fatalf("decode claim: %v", err)
	}

	content := base64.StdEncoding.EncodeToString([]byte("the report"))
	result, err = f.session.CallTool(ctx, &mcp.CallToolParams{
		Name: "artifact_put",
		Arguments: map[string]any{
			"run_id":      string(claimed.Run.ID),
			"name":        "report.txt",
			"media_type":  "text/plain",
			"content":     content,
			"request_key": "artifact-1",
		},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if result.IsError {
		t.Fatalf("the tool failed: %s", textOf(result))
	}
	var artifact domain.Artifact
	if err := json.Unmarshal([]byte(textOf(result)), &artifact); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q", artifact.State)
	}

	result, err = f.session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "artifact_get",
		Arguments: map[string]any{"artifact_id": string(artifact.ID)},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if result.IsError {
		t.Fatalf("the tool failed: %s", textOf(result))
	}
	var downloaded struct {
		Content string `json:"content"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &downloaded); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	decoded, err := base64.StdEncoding.DecodeString(downloaded.Content)
	if err != nil {
		t.Fatalf("decode content: %v", err)
	}
	if string(decoded) != "the report" {
		t.Fatalf("content = %q", decoded)
	}
}

func TestEventListReturnsTheSameCursorSequence(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	result, err := f.session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "task_create",
		Arguments: map[string]any{"title": "with events"},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	var created domain.Task
	if err := json.Unmarshal([]byte(textOf(result)), &created); err != nil {
		t.Fatalf("decode task: %v", err)
	}

	result, err = f.session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "event_list",
		Arguments: map[string]any{"task_id": string(created.ID)},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if result.IsError {
		t.Fatalf("the tool failed: %s", textOf(result))
	}
	var page struct {
		Events []struct {
			Cursor int64 `json:"cursor"`
		} `json:"events"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &page); err != nil {
		t.Fatalf("decode events: %v", err)
	}
	if len(page.Events) == 0 {
		t.Fatal("the events must be listed")
	}
	for i := 1; i < len(page.Events); i++ {
		if page.Events[i].Cursor <= page.Events[i-1].Cursor {
			t.Fatal("the cursors must increase")
		}
	}
}

// A published server behind a reverse proxy accepts a request with a public
// host name: the DNS rebinding protection of the transport has to be off.
func TestHandlerAcceptsAPublicHostWhenTheProtectionIsOff(t *testing.T) {
	f := newFixture(t)
	deps := f.deps
	deps.DisableLocalhostProtection = true
	handler := mcpserver.Handler(deps)

	request := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader("{}"))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	request.Host = "taskmesh.example.com"
	// The server listens on the loopback: the protection of the transport
	// rejects a request with a foreign host name.
	request = request.WithContext(context.WithValue(request.Context(),
		http.LocalAddrContextKey, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8090}))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code == http.StatusForbidden {
		t.Fatalf("the request was rejected: %s", response.Body.String())
	}
}

// The protection stays on by default: a local server rejects a request with
// a foreign host name.
func TestHandlerRejectsAForeignHostByDefault(t *testing.T) {
	f := newFixture(t)
	handler := mcpserver.Handler(f.deps)

	request := httptest.NewRequest(http.MethodPost, "/mcp", strings.NewReader("{}"))
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set("Accept", "application/json, text/event-stream")
	request.Host = "taskmesh.example.com"
	// The server listens on the loopback: the protection of the transport
	// rejects a request with a foreign host name.
	request = request.WithContext(context.WithValue(request.Context(),
		http.LocalAddrContextKey, &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: 8090}))
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)

	if response.Code != http.StatusForbidden {
		t.Fatalf("status = %d, want 403", response.Code)
	}
}
