//go:build integration

package mcpserver_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"io/fs"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/mcpserver"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/comments"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	session *mcp.ClientSession
	server  *httptest.Server
	token   string
	deps    mcpserver.Dependencies
	// pool reads the persisted state directly: a replay must not leave a
	// second row, event or file behind.
	pool *pgxpool.Pool
	// storage is the root of the local artifact storage.
	storage string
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
			domain.ScopeTasksExecute, domain.ScopeReview, domain.ScopeTasksComment,
		},
		TokenHash: hash,
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	storageRoot := t.TempDir()

	f := &fixture{
		token:   raw,
		pool:    h.Pool,
		storage: storageRoot,
	}
	f.start(t)
	return f
}

// start builds the services, the handler and the client session over the same
// pool and the same artifact storage root. A test calls it again to model a
// restart of the MCP server with a new client session.
func (f *fixture) start(t *testing.T) {
	t.Helper()

	// Stop the previous server before the new one starts. The client session
	// goes first: its long-lived SSE stream keeps the handler of the old
	// server alive, so closing the server alone would wait for it.
	if f.session != nil {
		_ = f.session.Close()
	}
	if f.server != nil {
		f.server.Close()
	}

	storage, err := artifacts.NewLocalStorage(f.storage)
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	deps := mcpserver.Dependencies{
		Tasks:     tasks.NewService(f.pool),
		Claims:    claim.NewService(f.pool),
		Runs:      runs.NewService(f.pool, runs.DefaultLimits()),
		Commands:  commands.NewService(f.pool),
		Comments:  comments.NewService(f.pool),
		Artifacts: artifacts.NewService(f.pool, storage),
		Auth:      &auth.Authenticator{Store: pgauth.NewStore(f.pool)},
	}
	server := httptest.NewServer(mcpserver.Handler(deps))
	t.Cleanup(server.Close)

	transport := &mcp.StreamableClientTransport{
		Endpoint:   server.URL,
		HTTPClient: server.Client(),
	}
	transport.HTTPClient.Transport = authTransport{token: f.token}

	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1.0.0"}, nil)
	session, err := client.Connect(context.Background(), transport, nil)
	if err != nil {
		server.Close()
		t.Fatalf("Connect: %v", err)
	}
	t.Cleanup(func() { _ = session.Close() })

	f.server = server
	f.session = session
	f.deps = deps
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
		"artifact_put", "artifact_get", "event_list",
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

// call invokes a tool over the session and fails when the transport fails.
func (f *fixture) call(t *testing.T, name string, args map[string]any) *mcp.CallToolResult {
	t.Helper()
	result, err := f.session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      name,
		Arguments: args,
	})
	if err != nil {
		t.Fatalf("CallTool %s: %v", name, err)
	}
	return result
}

// callOK invokes a tool and fails when the tool reports an error.
func (f *fixture) callOK(t *testing.T, name string, args map[string]any) string {
	t.Helper()
	result := f.call(t, name, args)
	if result.IsError {
		t.Fatalf("%s failed: %s", name, textOf(result))
	}
	return textOf(result)
}

// errorCode returns the stable error code of a failed tool call.
func (f *fixture) errorCode(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()
	if !result.IsError {
		t.Fatalf("the tool must fail: %s", textOf(result))
	}
	var failure struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &failure); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	return failure.Code
}

// claimedRun creates a task and claims it with the given agent.
func (f *fixture) claimedRun(t *testing.T, title, claimKey string) (domain.Task, domain.Run) {
	t.Helper()

	var task domain.Task
	if err := json.Unmarshal([]byte(f.callOK(t, "task_create", map[string]any{
		"title": title,
	})), &task); err != nil {
		t.Fatalf("decode task: %v", err)
	}

	var claimed struct {
		Run domain.Run `json:"run"`
	}
	if err := json.Unmarshal([]byte(f.callOK(t, "task_claim", map[string]any{
		"task_id":     string(task.ID),
		"request_key": claimKey,
	})), &claimed); err != nil {
		t.Fatalf("decode claim: %v", err)
	}
	if claimed.Run.ID == "" {
		t.Fatalf("the task %s was not claimed", task.ID)
	}
	return task, claimed.Run
}

// artifactPutArgs builds a fresh argument map of the artifact_put tool.
func artifactPutArgs(runID domain.RunID, key, name string, content []byte) map[string]any {
	return map[string]any{
		"run_id":      string(runID),
		"name":        name,
		"media_type":  "text/plain",
		"content":     base64.StdEncoding.EncodeToString(content),
		"sha256":      sha256Hex(content),
		"request_key": key,
	}
}

// sha256Hex renders the SHA-256 checksum of the content.
func sha256Hex(content []byte) string {
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// countArtifacts returns the number of artifact rows of a run.
func (f *fixture) countArtifacts(t *testing.T, runID domain.RunID) int {
	t.Helper()
	var count int
	if err := f.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM artifacts WHERE run_id = $1`, runID).Scan(&count); err != nil {
		t.Fatalf("count artifacts: %v", err)
	}
	return count
}

// countArtifactEvents returns the number of artifact events of a task.
func (f *fixture) countArtifactEvents(t *testing.T, taskID domain.TaskID) int {
	t.Helper()
	var count int
	if err := f.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM task_events
		 WHERE task_id = $1 AND type LIKE 'artifact.%'`, taskID).Scan(&count); err != nil {
		t.Fatalf("count artifact events: %v", err)
	}
	return count
}

// countStoredFiles returns the number of stored content files.
func (f *fixture) countStoredFiles(t *testing.T) int {
	t.Helper()
	count := 0
	err := filepath.WalkDir(f.storage, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			count++
		}
		return nil
	})
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("walk storage: %v", err)
	}
	return count
}

// The request key stays mandatory: without it the artifact must not be
// created, and the error stays invalid_request (SPEC IDEM-001, ART-001).
func TestArtifactPutWithoutRequestKeyIsRejected(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "artifact without key", "claim-1")

	cases := map[string]map[string]any{
		"missing": artifactPutArgs(run.ID, "", "report.txt", []byte("the report")),
		"blank":   artifactPutArgs(run.ID, "   ", "report.txt", []byte("the report")),
	}
	for name, args := range cases {
		t.Run(name, func(t *testing.T) {
			args := args
			delete(args, "request_key")
			if name == "blank" {
				args["request_key"] = "   "
			}

			result := f.call(t, "artifact_put", args)
			if code := f.errorCode(t, result); code != string(domain.CodeInvalidRequest) {
				t.Fatalf("code = %q, want invalid_request", code)
			}
			if count := f.countArtifacts(t, run.ID); count != 0 {
				t.Fatalf("artifacts = %d, want 0", count)
			}
			if count := f.countArtifactEvents(t, task.ID); count != 0 {
				t.Fatalf("artifact events = %d, want 0", count)
			}
			if count := f.countStoredFiles(t); count != 0 {
				t.Fatalf("stored files = %d, want 0", count)
			}
		})
	}
}

// A replay with the same key and the same payload returns the same finalized
// artifact and the same response; no second artifact, file or event appears
// (SPEC IDEM-002, ACC-023).
func TestArtifactPutReplaysTheSameResponse(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "artifact replay", "claim-1")
	content := []byte("the report")

	first := f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))
	var artifact domain.Artifact
	if err := json.Unmarshal([]byte(first), &artifact); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", artifact.State)
	}
	if artifact.SHA256 != sha256Hex(content) {
		t.Fatalf("sha256 = %q, want %q", artifact.SHA256, sha256Hex(content))
	}

	replay := f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))
	if replay != first {
		t.Fatalf("the replay returned another response:\nfirst:  %s\nreplay: %s", first, replay)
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

// The replay stays valid after the run left the active state: the stored
// response is returned before the active/fencing checks (SPEC IDEM-002).
func TestArtifactPutReplayAfterTheRunCompleted(t *testing.T) {
	f := newFixture(t)
	_, run := f.claimedRun(t, "artifact replay after completion", "claim-1")
	content := []byte("the report")

	first := f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))

	f.callOK(t, "task_complete", map[string]any{
		"run_id":        string(run.ID),
		"fencing_token": run.FencingToken,
		"result":        map[string]any{"outcome": "success"},
	})

	result := f.call(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))
	if result.IsError {
		t.Fatalf("the replay must return the stored response after the run completed: %s", textOf(result))
	}
	if textOf(result) != first {
		t.Fatalf("the replay returned another response:\nfirst:  %s\nreplay: %s", first, textOf(result))
	}
}

// The same key with another payload is a conflict, not a replay.
func TestArtifactPutRejectsAKeyReusedWithAnotherPayload(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "artifact conflict payload", "claim-1")
	content := []byte("the report")

	f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))

	for name, args := range map[string]map[string]any{
		"other content": artifactPutArgs(run.ID, "artifact-1", "report.txt", []byte("another report")),
		"other name":    artifactPutArgs(run.ID, "artifact-1", "other.txt", content),
	} {
		t.Run(name, func(t *testing.T) {
			result := f.call(t, "artifact_put", args)
			if code := f.errorCode(t, result); code != string(domain.CodeIdempotencyConflict) {
				t.Fatalf("code = %q, want idempotency_conflict", code)
			}
		})
	}

	if count := f.countArtifacts(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
	if count := f.countArtifactEvents(t, task.ID); count != 2 {
		t.Fatalf("artifact events = %d, want 2", count)
	}
	if count := f.countStoredFiles(t); count != 1 {
		t.Fatalf("stored files = %d, want 1", count)
	}
}

// The same key and payload against another run is a conflict, so the stored
// response of the first run is never replayed for a foreign target
// (SPEC IDEM-001).
func TestArtifactPutRejectsAKeyReusedForAnotherRun(t *testing.T) {
	f := newFixture(t)
	_, firstRun := f.claimedRun(t, "artifact conflict target", "claim-1")
	secondTask, secondRun := f.claimedRun(t, "another artifact conflict target", "claim-2")
	content := []byte("the report")

	f.callOK(t, "artifact_put", artifactPutArgs(firstRun.ID, "artifact-1", "report.txt", content))

	result := f.call(t, "artifact_put", artifactPutArgs(secondRun.ID, "artifact-1", "report.txt", content))
	if code := f.errorCode(t, result); code != string(domain.CodeIdempotencyConflict) {
		t.Fatalf("code = %q, want idempotency_conflict", code)
	}

	if count := f.countArtifacts(t, secondRun.ID); count != 0 {
		t.Fatalf("artifacts of the second run = %d, want 0", count)
	}
	if count := f.countArtifactEvents(t, secondTask.ID); count != 0 {
		t.Fatalf("artifact events of the second task = %d, want 0", count)
	}
	if count := f.countStoredFiles(t); count != 1 {
		t.Fatalf("stored files = %d, want 1", count)
	}
}

// createOverREST uploads the artifact through the service with the REST
// transport identity. The adapter of the HTTP API is not needed: the
// fingerprint only depends on the transport, the target and the payload.
func (f *fixture) createOverREST(t *testing.T, runID domain.RunID,
	key, name string, content []byte) error {

	t.Helper()
	principal, err := f.deps.Auth.Authenticate(context.Background(), "Bearer "+f.token)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	_, err = f.deps.Artifacts.Create(context.Background(), principal, artifacts.CreateRequest{
		RunID:      runID,
		Name:       name,
		MediaType:  "text/plain",
		Content:    bytes.NewReader(content),
		RequestKey: domain.RequestKey(key),
		Transport:  artifacts.TransportREST,
	})
	return err
}

// The fingerprint of an MCP upload uses the tool name and the fingerprint of
// a REST upload the normalized route (SPEC IDEM-001): the same key with the
// same payload over another transport is a conflict, not a replay (ACC-023).
func TestArtifactFingerprintSeparatesTheMCPTransportFromTheRESTTransport(t *testing.T) {
	content := []byte("the report")

	t.Run("MCP then REST", func(t *testing.T) {
		f := newFixture(t)
		task, run := f.claimedRun(t, "artifact cross transport", "claim-1")

		f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))

		err := f.createOverREST(t, run.ID, "artifact-1", "report.txt", content)
		if err == nil {
			t.Fatal("the REST upload must not replay the MCP response")
		}
		if code := domain.CodeOf(err); code != domain.CodeIdempotencyConflict {
			t.Fatalf("code = %q, want idempotency_conflict", code)
		}
		if count := f.countArtifacts(t, run.ID); count != 1 {
			t.Fatalf("artifacts = %d, want 1", count)
		}
		if count := f.countArtifactEvents(t, task.ID); count != 2 {
			t.Fatalf("artifact events = %d, want 2", count)
		}
		if count := f.countStoredFiles(t); count != 1 {
			t.Fatalf("stored files = %d, want 1", count)
		}
	})

	t.Run("REST then MCP", func(t *testing.T) {
		f := newFixture(t)
		task, run := f.claimedRun(t, "artifact cross transport", "claim-1")

		if err := f.createOverREST(t, run.ID, "artifact-1", "report.txt", content); err != nil {
			t.Fatalf("Create over REST: %v", err)
		}

		result := f.call(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))
		if code := f.errorCode(t, result); code != string(domain.CodeIdempotencyConflict) {
			t.Fatalf("code = %q, want idempotency_conflict", code)
		}
		if count := f.countArtifacts(t, run.ID); count != 1 {
			t.Fatalf("artifacts = %d, want 1", count)
		}
		if count := f.countArtifactEvents(t, task.ID); count != 1 {
			t.Fatalf("artifact events = %d, want 1 (staged only)", count)
		}
		if count := f.countStoredFiles(t); count != 1 {
			t.Fatalf("stored files = %d, want 1", count)
		}
	})
}

// createStagedOverMCP uploads the artifact through the service with the MCP
// transport identity and stops before the finalization, so the artifact stays
// staged.
func (f *fixture) createStagedOverMCP(t *testing.T, runID domain.RunID,
	key, name string, content []byte) domain.Artifact {

	t.Helper()
	principal, err := f.deps.Auth.Authenticate(context.Background(), "Bearer "+f.token)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	artifact, err := f.deps.Artifacts.Create(context.Background(), principal, artifacts.CreateRequest{
		RunID:      runID,
		Name:       name,
		MediaType:  "text/plain",
		Content:    bytes.NewReader(content),
		RequestKey: domain.RequestKey(key),
		Small:      true,
		Transport:  artifacts.TransportMCP,
		Tool:       artifacts.MCPTool,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if artifact.State != domain.ArtifactStateStaged {
		t.Fatalf("state = %q, want staged", artifact.State)
	}
	return artifact
}

// A staged artifact of an active run is published by the retry: the one-shot
// operation completes instead of creating a second artifact
// (SPEC IDEM-001, ART-002).
func TestArtifactPutFinalizesAStagedReplay(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "staged artifact replay", "claim-1")
	content := []byte("the report")

	staged := f.createStagedOverMCP(t, run.ID, "artifact-1", "report.txt", content)

	var artifact domain.Artifact
	if err := json.Unmarshal([]byte(f.callOK(t, "artifact_put",
		artifactPutArgs(run.ID, "artifact-1", "report.txt", content))), &artifact); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	if artifact.ID != staged.ID {
		t.Fatalf("artifact = %s, want the stored %s", artifact.ID, staged.ID)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", artifact.State)
	}
	if count := f.countArtifacts(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
	if count := f.countArtifactEvents(t, task.ID); count != 2 {
		t.Fatalf("artifact events = %d, want 2", count)
	}
	if count := f.countStoredFiles(t); count != 1 {
		t.Fatalf("stored files = %d, want 1", count)
	}
}

// A staged artifact whose run is no longer active cannot be published: the
// retry fails with invalid_state like the REST transport instead of reporting
// the staged metadata as a success (SPEC IDEM-001, ART-002).
func TestArtifactPutFailsAStagedReplayAfterTheRunCompleted(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "staged artifact after completion", "claim-1")
	content := []byte("the report")

	staged := f.createStagedOverMCP(t, run.ID, "artifact-1", "report.txt", content)

	f.callOK(t, "task_complete", map[string]any{
		"run_id":        string(run.ID),
		"fencing_token": run.FencingToken,
		"result":        map[string]any{"outcome": "success"},
	})

	result := f.call(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))
	if !result.IsError {
		t.Fatalf("the staged artifact must not be reported as a success: %s", textOf(result))
	}
	var failure struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal([]byte(textOf(result)), &failure); err != nil {
		t.Fatalf("decode error: %v", err)
	}
	if failure.Code != string(domain.CodeInvalidState) {
		t.Fatalf("code = %q, want invalid_state", failure.Code)
	}
	if !strings.Contains(failure.Message, "cannot finalize") {
		t.Fatalf("message = %q, want a finalization error", failure.Message)
	}

	var state string
	if err := f.pool.QueryRow(context.Background(),
		`SELECT state FROM artifacts WHERE id = $1`, staged.ID).Scan(&state); err != nil {
		t.Fatalf("read artifact state: %v", err)
	}
	if state != string(domain.ArtifactStateStaged) {
		t.Fatalf("state = %q, want staged", state)
	}
	if count := f.countArtifacts(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
	if count := f.countArtifactEvents(t, task.ID); count != 1 {
		t.Fatalf("artifact events = %d, want 1 (staged only)", count)
	}
	if count := f.countStoredFiles(t); count != 1 {
		t.Fatalf("stored files = %d, want 1", count)
	}
}
