//go:build integration

package acceptance

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/httpapi"
	"github.com/taskmesh/taskmesh/internal/mcpserver"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// fdFixture runs the REST and MCP transports over one isolated PostgreSQL
// schema. Every scenario sees the same database through both transports, so
// the findings delivery cycle is checked end to end instead of by SQL mocks.
type fdFixture struct {
	t          *testing.T
	harness    *testkit.Harness
	store      *pgauth.Store
	httpServer *httptest.Server
	mcpServer  *httptest.Server
	projectA   domain.ProjectID
	projectB   domain.ProjectID
	agents     map[string]*fdAgent
	sessions   map[domain.AgentID]*mcp.ClientSession
}

type fdAgent struct {
	id        domain.AgentID
	projectID domain.ProjectID
	token     string
}

func newFindingsFixture(t *testing.T) *fdFixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()
	store := pgauth.NewStore(h.Pool)

	projectA, err := store.CreateProject(ctx, "findings-alpha")
	if err != nil {
		t.Fatalf("CreateProject alpha: %v", err)
	}
	projectB, err := store.CreateProject(ctx, "findings-beta")
	if err != nil {
		t.Fatalf("CreateProject beta: %v", err)
	}

	storage, err := artifacts.NewLocalStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	taskService := tasks.NewService(h.Pool)
	claimService := claim.NewService(h.Pool)
	runService := runs.NewService(h.Pool, runs.DefaultLimits())
	commandService := commands.NewService(h.Pool)
	artifactService := artifacts.NewService(h.Pool, storage)
	authenticator := &auth.Authenticator{Store: store}

	httpHandler := httpapi.New(httpapi.Dependencies{
		Tasks:     taskService,
		Claims:    claimService,
		Runs:      runService,
		Commands:  commandService,
		Artifacts: artifactService,
		Auth:      authenticator,
		Health:    app.NewHealthHandler(h.Pool, 0, "test"),
		Limits: httpapi.Limits{
			MaxRequestBytes:    1 << 20,
			RateLimitPerMinute: 10000,
			RateBurst:          10000,
		},
		RateLimiter: ratelimit.New(10000, 10000),
	})
	mcpHandler := mcpserver.Handler(mcpserver.Dependencies{
		Tasks:     taskService,
		Claims:    claimService,
		Runs:      runService,
		Commands:  commandService,
		Artifacts: artifactService,
		Auth:      authenticator,
		Limits: mcpserver.Limits{
			MaxRequestBytes:    1 << 20,
			RateLimitPerMinute: 10000,
			RateBurst:          10000,
			MaxArtifactBytes:   1 << 20,
		},
		RateLimiter: ratelimit.New(10000, 10000),
	})

	f := &fdFixture{
		t:        t,
		harness:  h,
		store:    store,
		projectA: projectA.ID,
		projectB: projectB.ID,
		agents:   make(map[string]*fdAgent),
		sessions: make(map[domain.AgentID]*mcp.ClientSession),
	}
	f.httpServer = httptest.NewServer(httpHandler)
	f.mcpServer = httptest.NewServer(mcpHandler)
	t.Cleanup(func() {
		for _, session := range f.sessions {
			_ = session.Close()
		}
		f.mcpServer.Close()
		f.httpServer.Close()
	})

	allScopes := []domain.Scope{
		domain.ScopeTasksRead, domain.ScopeTasksCreate,
		domain.ScopeTasksExecute, domain.ScopeReview, domain.ScopeAdministration,
	}
	f.addAgent("workerA", projectA.ID, allScopes, []domain.Capability{domain.CapabilityHTTP})
	f.addAgent("workerB", projectA.ID, allScopes, []domain.Capability{domain.CapabilityHTTP})
	f.addAgent("reviewer", projectA.ID,
		[]domain.Scope{domain.ScopeTasksRead, domain.ScopeReview},
		[]domain.Capability{domain.CapabilityHTTP})
	f.addAgent("foreign", projectB.ID, allScopes, []domain.Capability{domain.CapabilityHTTP})
	f.addAgent("noRead", projectA.ID,
		[]domain.Scope{domain.ScopeTasksCreate, domain.ScopeTasksExecute},
		[]domain.Capability{domain.CapabilityHTTP})
	f.addAgent("noReview", projectA.ID,
		[]domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksCreate, domain.ScopeTasksExecute},
		[]domain.Capability{domain.CapabilityHTTP})
	return f
}

func (f *fdFixture) addAgent(name string, projectID domain.ProjectID,
	scopes []domain.Scope, capabilities []domain.Capability) *fdAgent {
	f.t.Helper()
	raw, hash, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		f.t.Fatalf("Generate token: %v", err)
	}
	_, err = f.store.CreateAgent(context.Background(), domain.Agent{
		ProjectID:    projectID,
		Name:         name,
		Scopes:       scopes,
		Capabilities: capabilities,
		TokenHash:    hash,
	})
	if err != nil {
		f.t.Fatalf("CreateAgent %s: %v", name, err)
	}
	// CreateAgent does not return the token hash, so the synthetic name maps
	// to the stored identity through the token itself.
	agent := &fdAgent{token: raw, projectID: projectID}
	// Resolve the generated id by authenticating the token once.
	principal, authErr := (&auth.Authenticator{Store: f.store}).Authenticate(context.Background(), "Bearer "+raw)
	if authErr != nil {
		f.t.Fatalf("Authenticate %s: %v", name, authErr)
	}
	agent.id = principal.AgentID
	f.agents[name] = agent
	return agent
}

func (f *fdFixture) agent(name string) *fdAgent {
	f.t.Helper()
	agent, ok := f.agents[name]
	if !ok {
		f.t.Fatalf("unknown agent %q", name)
	}
	return agent
}

func (f *fdFixture) doHTTP(agentName, method, path string, body any) (int, []byte) {
	f.t.Helper()
	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			f.t.Fatalf("marshal body: %v", err)
		}
		reader = bytes.NewReader(encoded)
	}
	request, err := http.NewRequest(method, f.httpServer.URL+path, reader)
	if err != nil {
		f.t.Fatalf("build request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+f.agent(agentName).token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := f.httpServer.Client().Do(request)
	if err != nil {
		f.t.Fatalf("send request %s %s: %v", method, path, err)
	}
	defer func() { _ = response.Body.Close() }()
	data, err := io.ReadAll(response.Body)
	if err != nil {
		f.t.Fatalf("read response: %v", err)
	}
	return response.StatusCode, data
}

func (f *fdFixture) httpOK(agentName, method, path string, body any) []byte {
	f.t.Helper()
	status, data := f.doHTTP(agentName, method, path, body)
	if status != http.StatusOK && status != http.StatusCreated {
		f.t.Fatalf("%s %s as %s: status %d: %s", method, path, agentName, status, data)
	}
	return data
}

func (f *fdFixture) httpError(agentName, method, path string, body any,
	allowedStatus []int, allowedCodes ...string) (int, string, []byte) {
	f.t.Helper()
	status, data := f.doHTTP(agentName, method, path, body)
	matchedStatus := false
	for _, want := range allowedStatus {
		if status == want {
			matchedStatus = true
			break
		}
	}
	if !matchedStatus {
		f.t.Fatalf("%s %s as %s: status %d, want one of %v: %s",
			method, path, agentName, status, allowedStatus, data)
	}
	code := errorCode(f.t, data)
	matchedCode := false
	for _, want := range allowedCodes {
		if code == want {
			matchedCode = true
			break
		}
	}
	if !matchedCode {
		f.t.Fatalf("%s %s as %s: code %q, want one of %v: %s",
			method, path, agentName, code, allowedCodes, data)
	}
	return status, code, data
}

// fdAuthTransport adds the bearer token of an agent to every MCP request.
type fdAuthTransport struct {
	token string
}

func (t fdAuthTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.Header.Set("Authorization", "Bearer "+t.token)
	return http.DefaultTransport.RoundTrip(request)
}

func (f *fdFixture) session(agentName string) *mcp.ClientSession {
	f.t.Helper()
	agent := f.agent(agentName)
	if session, ok := f.sessions[agent.id]; ok {
		return session
	}
	transport := &mcp.StreamableClientTransport{
		Endpoint:   f.mcpServer.URL,
		HTTPClient: &http.Client{Transport: fdAuthTransport{token: agent.token}},
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "findings-test", Version: "1.0.0"}, nil)
	session, err := client.Connect(context.Background(), transport, nil)
	if err != nil {
		f.t.Fatalf("Connect %s: %v", agentName, err)
	}
	f.sessions[agent.id] = session
	return session
}

func (f *fdFixture) mcpCall(agentName, tool string, args map[string]any) *mcp.CallToolResult {
	f.t.Helper()
	result, err := f.session(agentName).CallTool(context.Background(), &mcp.CallToolParams{
		Name:      tool,
		Arguments: args,
	})
	if err != nil {
		f.t.Fatalf("CallTool %s as %s: %v", tool, agentName, err)
	}
	return result
}

func (f *fdFixture) mcpOK(agentName, tool string, args map[string]any) string {
	f.t.Helper()
	result := f.mcpCall(agentName, tool, args)
	if result.IsError {
		f.t.Fatalf("%s as %s failed: %s", tool, agentName, fdText(result))
	}
	return fdText(result)
}

func (f *fdFixture) mcpError(agentName, tool string, args map[string]any,
	allowedCodes ...string) (string, string) {
	f.t.Helper()
	result := f.mcpCall(agentName, tool, args)
	if !result.IsError {
		f.t.Fatalf("%s as %s must fail: %s", tool, agentName, fdText(result))
	}
	text := fdText(result)
	var failure struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	}
	if err := json.Unmarshal([]byte(text), &failure); err != nil {
		f.t.Fatalf("decode MCP error %q: %v", text, err)
	}
	matched := false
	for _, want := range allowedCodes {
		if failure.Code == want {
			matched = true
			break
		}
	}
	if !matched {
		f.t.Fatalf("%s as %s: code %q, want one of %v: %s",
			tool, agentName, failure.Code, allowedCodes, text)
	}
	return failure.Code, text
}

func fdText(result *mcp.CallToolResult) string {
	for _, content := range result.Content {
		if text, ok := content.(*mcp.TextContent); ok {
			return text.Text
		}
	}
	return ""
}

func fdDecode(t *testing.T, data []byte, target any) {
	t.Helper()
	if err := json.Unmarshal(data, target); err != nil {
		t.Fatalf("decode %s: %v", data, err)
	}
}

func (f *fdFixture) createTask(agentName string, body map[string]any) domain.Task {
	f.t.Helper()
	data := f.httpOK(agentName, http.MethodPost, "/v1/tasks", body)
	var task domain.Task
	fdDecode(f.t, data, &task)
	return task
}

type fdTaskDetail struct {
	Task       domain.Task     `json:"task"`
	Reviews    []domain.Review `json:"reviews"`
	LastReview *domain.Review  `json:"last_review"`
	Runs       []domain.Run    `json:"runs"`
}

func (f *fdFixture) taskREST(agentName string, taskID domain.TaskID) fdTaskDetail {
	f.t.Helper()
	data := f.httpOK(agentName, http.MethodGet, "/v1/tasks/"+string(taskID), nil)
	var detail fdTaskDetail
	fdDecode(f.t, data, &detail)
	return detail
}

func (f *fdFixture) taskMCP(agentName string, taskID domain.TaskID) fdTaskDetail {
	f.t.Helper()
	text := f.mcpOK(agentName, "task_get", map[string]any{"task_id": string(taskID)})
	var detail fdTaskDetail
	fdDecode(f.t, []byte(text), &detail)
	return detail
}

type fdClaimResult struct {
	Claimed      bool                `json:"claimed"`
	Reason       string              `json:"reason,omitempty"`
	Task         *domain.Task        `json:"task,omitempty"`
	Run          *domain.Run         `json:"run,omitempty"`
	Handoff      *domain.GitHandoff  `json:"handoff,omitempty"`
	Continuation *claim.Continuation `json:"continuation,omitempty"`
}

func (f *fdFixture) claimREST(agentName string, taskID *domain.TaskID,
	requestKey string) (fdClaimResult, []byte) {
	f.t.Helper()
	body := map[string]any{"request_key": requestKey}
	if taskID != nil {
		body["task_id"] = string(*taskID)
	}
	data := f.httpOK(agentName, http.MethodPost, "/v1/claims", body)
	var result fdClaimResult
	fdDecode(f.t, data, &result)
	return result, data
}

func (f *fdFixture) claimMCP(agentName string, taskID *domain.TaskID,
	requestKey string) (fdClaimResult, string) {
	f.t.Helper()
	args := map[string]any{"request_key": requestKey}
	if taskID != nil {
		args["task_id"] = string(*taskID)
	}
	text := f.mcpOK(agentName, "task_claim", args)
	var result fdClaimResult
	fdDecode(f.t, []byte(text), &result)
	return result, text
}

type fdTerminalResult struct {
	Run    domain.Run        `json:"run"`
	Task   domain.Task       `json:"task"`
	Status domain.TaskStatus `json:"status"`
}

func (f *fdFixture) completeREST(agentName string, run domain.Run,
	result map[string]any, requestKey string) fdTerminalResult {
	f.t.Helper()
	body := map[string]any{
		"fencing_token": run.FencingToken,
		"result":        result,
	}
	if requestKey != "" {
		body["request_key"] = requestKey
	}
	data := f.httpOK(agentName, http.MethodPost,
		fmt.Sprintf("/v1/runs/%s/complete", run.ID), body)
	var outcome fdTerminalResult
	fdDecode(f.t, data, &outcome)
	return outcome
}

func fdFinding(id, severity, path string, line int, body string, required bool) map[string]any {
	finding := map[string]any{
		"id":       id,
		"severity": severity,
		"body":     body,
		"required": required,
	}
	if path != "" {
		finding["path"] = path
	}
	if line != 0 {
		finding["line"] = line
	}
	return finding
}

func (f *fdFixture) reviewREST(agentName string, taskID domain.TaskID, runID domain.RunID,
	taskRevision int64, headCommit, decision, summary string,
	findings []map[string]any, requestKey string) commands.ReviewResult {
	f.t.Helper()
	body := map[string]any{
		"run_id":        string(runID),
		"task_revision": taskRevision,
		"decision":      decision,
		"summary":       summary,
		"findings":      findings,
	}
	if headCommit != "" {
		body["head_commit"] = headCommit
	}
	if requestKey != "" {
		body["request_key"] = requestKey
	}
	data := f.httpOK(agentName, http.MethodPost,
		fmt.Sprintf("/v1/tasks/%s/review", taskID), body)
	var result commands.ReviewResult
	fdDecode(f.t, data, &result)
	return result
}

func (f *fdFixture) reviewMCP(agentName string, taskID domain.TaskID, runID domain.RunID,
	taskRevision int64, headCommit, decision, summary string,
	findings []map[string]any, requestKey string) commands.ReviewResult {
	f.t.Helper()
	args := map[string]any{
		"task_id":       string(taskID),
		"run_id":        string(runID),
		"task_revision": taskRevision,
		"decision":      decision,
		"summary":       summary,
		"findings":      findings,
	}
	if headCommit != "" {
		args["head_commit"] = headCommit
	}
	if requestKey != "" {
		args["request_key"] = requestKey
	}
	text := f.mcpOK(agentName, "task_review", args)
	var result commands.ReviewResult
	fdDecode(f.t, []byte(text), &result)
	return result
}

func (f *fdFixture) handoffREST(agentName string, runID domain.RunID) githandoff.ReviewerHandoff {
	f.t.Helper()
	data := f.httpOK(agentName, http.MethodGet,
		fmt.Sprintf("/v1/runs/%s/git-handoff", runID), nil)
	var handoff githandoff.ReviewerHandoff
	fdDecode(f.t, data, &handoff)
	return handoff
}

func (f *fdFixture) handoffMCP(agentName string, runID domain.RunID) githandoff.ReviewerHandoff {
	f.t.Helper()
	text := f.mcpOK(agentName, "run_git_handoff_get", map[string]any{"run_id": string(runID)})
	var handoff githandoff.ReviewerHandoff
	fdDecode(f.t, []byte(text), &handoff)
	return handoff
}

type fdEvent struct {
	Cursor    int64           `json:"cursor"`
	TaskID    *domain.TaskID  `json:"task_id,omitempty"`
	RunID     *domain.RunID   `json:"run_id,omitempty"`
	AgentID   *domain.AgentID `json:"agent_id,omitempty"`
	Type      string          `json:"type"`
	Data      map[string]any  `json:"data,omitempty"`
	CreatedAt string          `json:"created_at"`
}

type fdEventPage struct {
	Events []fdEvent `json:"events"`
}

func (f *fdFixture) eventsREST(agentName string, taskID domain.TaskID) []fdEvent {
	f.t.Helper()
	data := f.httpOK(agentName, http.MethodGet, "/v1/events?task_id="+string(taskID), nil)
	var page fdEventPage
	fdDecode(f.t, data, &page)
	return page.Events
}

func (f *fdFixture) eventsMCP(agentName string, taskID domain.TaskID) []fdEvent {
	f.t.Helper()
	text := f.mcpOK(agentName, "event_list", map[string]any{"task_id": string(taskID)})
	var page fdEventPage
	fdDecode(f.t, []byte(text), &page)
	return page.Events
}

func (f *fdFixture) count(query string, args ...any) int {
	f.t.Helper()
	var count int
	if err := f.harness.Pool.QueryRow(context.Background(), query, args...).Scan(&count); err != nil {
		f.t.Fatalf("count query %q: %v", query, err)
	}
	return count
}

func fdFindingsByID(findings []domain.ReviewFinding) map[string]domain.ReviewFinding {
	result := make(map[string]domain.ReviewFinding, len(findings))
	for _, finding := range findings {
		result[string(finding.ID)] = finding
	}
	return result
}

func fdAssertFindings(t *testing.T, where string, got []domain.ReviewFinding,
	want []domain.ReviewFinding) {
	t.Helper()
	if got == nil {
		t.Fatalf("%s: findings slice is nil, want an array", where)
	}
	if len(got) != len(want) {
		t.Fatalf("%s: findings = %d, want %d: %+v", where, len(got), len(want), got)
	}
	gotMap := fdFindingsByID(got)
	for _, expected := range want {
		actual, ok := gotMap[string(expected.ID)]
		if !ok {
			t.Fatalf("%s: finding %s is missing: %+v", where, expected.ID, got)
		}
		if actual.Severity != expected.Severity || actual.Path != expected.Path ||
			actual.Line != expected.Line || actual.Body != expected.Body ||
			actual.Required != expected.Required {
			t.Fatalf("%s: finding %s = %+v, want %+v", where, expected.ID, actual, expected)
		}
	}
}

func fdSnapshotContent(snapshot domain.TaskSnapshot) domain.TaskSnapshot {
	// The lifecycle revision grows with state transitions. FIND-002 keeps
	// the content of the requirements immutable across changes_requested
	// and delivery, so ContentRevision must stay exactly equal too.
	snapshot.Revision = 0
	return snapshot
}

const (
	fdBaseCommit = "1111111111111111111111111111111111111111"
	fdHeadH1     = "2222222222222222222222222222222222222222"
	fdHeadH2     = "3333333333333333333333333333333333333333"
)

// TestFindingsDeliveryNonGitCycleRESTAndMCP covers S-FND-01, S-FND-02,
// S-FND-06, S-FND-07 (approved projection), S-FND-08 (content revision) and
// S-FND-09/S-FND-17 (REST/MCP parity for task_get and task_claim) on a
// non-Git task (FIND-001..004, FIND-007..009, FIND-011..013).
func TestFindingsDeliveryNonGitCycleRESTAndMCP(t *testing.T) {
	f := newFindingsFixture(t)

	task := f.createTask("workerA", map[string]any{
		"title":               "reviewed parser",
		"instructions":        "keep the parser contract",
		"acceptance_criteria": []string{"the token stream is complete"},
		"review_policy":       string(domain.ReviewPolicyRequired),
	})
	if task.Revision != 1 || task.ContentRevision != 1 {
		t.Fatalf("created revision/content = %d/%d, want 1/1",
			task.Revision, task.ContentRevision)
	}

	claimed1, rawClaim1 := f.claimREST("workerA", &task.ID, "claim-cycle-1")
	if !claimed1.Claimed || claimed1.Run == nil {
		t.Fatalf("first claim failed: %s", rawClaim1)
	}
	if strings.Contains(string(rawClaim1), `"continuation"`) {
		t.Fatalf("ordinary claim carries a continuation block: %s", rawClaim1)
	}
	run1 := *claimed1.Run
	run1Snapshot := run1.TaskSnapshot

	completed1 := f.completeREST("workerA", run1,
		map[string]any{"outcome": "success", "summary": "parser ready"}, "complete-cycle-1")
	if completed1.Task.Status != domain.TaskStatusReview {
		t.Fatalf("status after complete = %q, want review", completed1.Task.Status)
	}

	// A task without a review projects reviews:[] and last_review:null on
	// both transports.
	beforeREST := f.taskREST("workerA", task.ID)
	beforeMCP := f.taskMCP("workerA", task.ID)
	for name, detail := range map[string]fdTaskDetail{"REST": beforeREST, "MCP": beforeMCP} {
		if detail.Reviews == nil || len(detail.Reviews) != 0 {
			t.Fatalf("%s reviews before review = %#v, want empty array", name, detail.Reviews)
		}
		if detail.LastReview != nil {
			t.Fatalf("%s last_review before review = %+v, want null", name, detail.LastReview)
		}
	}

	// S-FND-01: REST review with two findings.
	review1 := f.reviewREST("reviewer", task.ID, run1.ID, completed1.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "Исправить парсер",
		[]map[string]any{
			fdFinding("11111111-1111-4111-8111-111111111111", "major",
				"parser.go", 42, "теряется токен", true),
			fdFinding("22222222-2222-4222-8222-222222222222", "minor",
				"parser.go", 0, "имя переменной", false),
		}, "rev-cycle-1")
	if review1.Review.Decision != domain.ReviewDecisionChangesRequested {
		t.Fatalf("review decision = %q", review1.Review.Decision)
	}
	if len(review1.Review.Findings) != 2 {
		t.Fatalf("review findings = %d, want 2", len(review1.Review.Findings))
	}
	if review1.Task.Status != domain.TaskStatusReady {
		t.Fatalf("task status after changes_requested = %q, want ready", review1.Task.Status)
	}
	wantFindings1 := []domain.ReviewFinding{
		{ID: "11111111-1111-4111-8111-111111111111", Severity: "major",
			Path: "parser.go", Line: 42, Body: "теряется токен", Required: true},
		{ID: "22222222-2222-4222-8222-222222222222", Severity: "minor",
			Path: "parser.go", Body: "имя переменной", Required: false},
	}
	fdAssertFindings(t, "review response", review1.Review.Findings, wantFindings1)

	// AC-FND-01 / FIND-003: task_get over REST and MCP carries the same
	// last_review and reviews.
	afterREST := f.taskREST("workerA", task.ID)
	afterMCP := f.taskMCP("workerA", task.ID)
	for name, detail := range map[string]fdTaskDetail{"REST": afterREST, "MCP": afterMCP} {
		if detail.LastReview == nil {
			t.Fatalf("%s last_review is nil", name)
		}
		last := detail.LastReview
		if last.ID != review1.Review.ID || last.RunID != run1.ID ||
			last.TaskRevision != review1.Review.TaskRevision ||
			last.Decision != domain.ReviewDecisionChangesRequested ||
			last.Summary != "Исправить парсер" {
			t.Fatalf("%s last_review = %+v", name, last)
		}
		fdAssertFindings(t, name+" last_review", last.Findings, wantFindings1)
		if len(detail.Reviews) != 1 || detail.Reviews[0].ID != review1.Review.ID {
			t.Fatalf("%s reviews = %+v", name, detail.Reviews)
		}
	}
	if !reflect.DeepEqual(afterREST.LastReview, afterMCP.LastReview) {
		t.Fatalf("task_get parity mismatch:\nREST: %+v\nMCP:  %+v",
			afterREST.LastReview, afterMCP.LastReview)
	}
	if !reflect.DeepEqual(afterREST.Reviews, afterMCP.Reviews) {
		t.Fatalf("reviews parity mismatch:\nREST: %+v\nMCP:  %+v",
			afterREST.Reviews, afterMCP.Reviews)
	}

	// FIND-002 / S-FND-08: task content did not change; the review is bound
	// to the content revision it checked, while the lifecycle revision grows
	// on claim, complete and review transitions.
	if afterREST.Task.Instructions != task.Instructions ||
		!reflect.DeepEqual(afterREST.Task.AcceptanceCriteria, task.AcceptanceCriteria) {
		t.Fatalf("task content changed after review: %+v", afterREST.Task)
	}
	if completed1.Task.Revision != 3 || completed1.Task.ContentRevision != 1 {
		t.Fatalf("after complete revision/content = %d/%d, want 3/1",
			completed1.Task.Revision, completed1.Task.ContentRevision)
	}
	if review1.Review.TaskRevision != completed1.Task.ContentRevision ||
		review1.Review.ContentRevision != completed1.Task.ContentRevision {
		t.Fatalf("review task_revision/content_revision = %d/%d, want content revision %d",
			review1.Review.TaskRevision, review1.Review.ContentRevision,
			completed1.Task.ContentRevision)
	}
	if afterREST.Task.Revision != 4 || afterREST.Task.ContentRevision != 1 {
		t.Fatalf("after review revision/content = %d/%d, want 4/1",
			afterREST.Task.Revision, afterREST.Task.ContentRevision)
	}

	// The reviewed run stays succeeded and is readable through the runs
	// projection.
	foundRun1 := false
	for _, run := range afterREST.Runs {
		if run.ID == run1.ID {
			foundRun1 = true
			if run.Status != domain.RunStatusSucceeded {
				t.Fatalf("reviewed run status = %q, want succeeded", run.Status)
			}
		}
	}
	if !foundRun1 {
		t.Fatalf("reviewed run %s is missing from task_get runs", run1.ID)
	}

	// FIND-006/FIND-007 (ACC-031): a non-Git run returns 200 with
	// git_available:false, null Git fields and the linked review findings.
	handoffREST := f.handoffREST("workerA", run1.ID)
	handoffMCP := f.handoffMCP("workerA", run1.ID)
	for name, handoff := range map[string]githandoff.ReviewerHandoff{
		"REST": handoffREST, "MCP": handoffMCP,
	} {
		if handoff.GitAvailable {
			t.Fatalf("%s non-Git handoff reports git_available=true", name)
		}
		if handoff.Profile != nil || handoff.Handoff != nil || handoff.HeadCommit != nil ||
			handoff.ResultRef != nil || handoff.BaseCommit != nil || handoff.TargetBranch != nil {
			t.Fatalf("%s non-Git handoff leaks Git fields: %+v", name, handoff)
		}
		if handoff.Review == nil || handoff.Review.ID != review1.Review.ID {
			t.Fatalf("%s non-Git handoff has no linked review: %+v", name, handoff.Review)
		}
		if handoff.ReviewID == nil || *handoff.ReviewID != review1.Review.ID {
			t.Fatalf("%s non-Git handoff review_id = %v", name, handoff.ReviewID)
		}
		if handoff.Summary == nil || *handoff.Summary != "Исправить парсер" {
			t.Fatalf("%s non-Git handoff summary = %v", name, handoff.Summary)
		}
		fdAssertFindings(t, name+" non-Git handoff", handoff.Findings, wantFindings1)
		if handoff.ContinuationOf != nil {
			t.Fatalf("%s non-Git handoff continuation_of = %v, want nil", name, handoff.ContinuationOf)
		}
	}
	if !reflect.DeepEqual(handoffREST, handoffMCP) {
		t.Fatalf("handoff parity mismatch:\nREST: %+v\nMCP:  %+v", handoffREST, handoffMCP)
	}

	// S-FND-02: the continuation claim over REST.
	claimed2, rawClaim2 := f.claimREST("workerA", &task.ID, "claim-cycle-rework")
	if !claimed2.Claimed || claimed2.Run == nil || claimed2.Continuation == nil {
		t.Fatalf("rework claim failed: %s", rawClaim2)
	}
	run2 := *claimed2.Run
	if run2.ID == run1.ID {
		t.Fatal("the rework claim reused the reviewed run")
	}
	if run2.ContinuationOf == nil || *run2.ContinuationOf != run1.ID {
		t.Fatalf("run.continuation_of = %v, want %s", run2.ContinuationOf, run1.ID)
	}
	if run2.ReviewID == nil || *run2.ReviewID != review1.Review.ID {
		t.Fatalf("run.review_id = %v, want %s", run2.ReviewID, review1.Review.ID)
	}
	if run2.FencingToken <= run1.FencingToken {
		t.Fatalf("fencing token did not grow: %d", run2.FencingToken)
	}
	if run2.TaskRevision != afterREST.Task.ContentRevision {
		t.Fatalf("run.task_revision = %d, want pre-claim content revision %d",
			run2.TaskRevision, afterREST.Task.ContentRevision)
	}
	if run2.TaskRevision != run1.TaskRevision || run2.TaskRevision != review1.Review.TaskRevision {
		t.Fatalf("content token changed across rework: run1=%d run2=%d review=%d",
			run1.TaskRevision, run2.TaskRevision, review1.Review.TaskRevision)
	}
	if run2.TaskSnapshot.ContentRevision != run2.TaskRevision ||
		run2.TaskSnapshot.Revision != afterREST.Task.Revision {
		t.Fatalf("run2 snapshot revision/content = %d/%d, want lifecycle %d and content %d",
			run2.TaskSnapshot.Revision, run2.TaskSnapshot.ContentRevision,
			afterREST.Task.Revision, run2.TaskRevision)
	}
	if run2.TaskLifecycleRevision == nil || *run2.TaskLifecycleRevision != afterREST.Task.Revision {
		t.Fatalf("run2 task_lifecycle_revision = %v, want %d",
			run2.TaskLifecycleRevision, afterREST.Task.Revision)
	}
	block := claimed2.Continuation
	if block.ReviewID != review1.Review.ID || block.ContinuationOf != run1.ID ||
		block.TaskRevision != review1.Review.TaskRevision ||
		block.ContentRevision != review1.Review.TaskRevision || block.HeadCommit != nil ||
		block.Summary != "Исправить парсер" {
		t.Fatalf("continuation block = %+v", block)
	}
	fdAssertFindings(t, "continuation findings", block.Findings, wantFindings1)
	if claimed2.Handoff != nil {
		t.Fatalf("a non-Git task claim returned a handoff: %+v", claimed2.Handoff)
	}
	if !reflect.DeepEqual(fdSnapshotContent(run1Snapshot), fdSnapshotContent(run2.TaskSnapshot)) {
		t.Fatalf("task_snapshot content changed:\nreviewed: %+v\nnew:      %+v",
			run1Snapshot, run2.TaskSnapshot)
	}

	// FIND-012: replay of the same request key returns the stored response
	// with the same continuation instead of allocating another run.
	replayed2, rawReplay2 := f.claimREST("workerA", &task.ID, "claim-cycle-rework")
	if replayed2.Run == nil || replayed2.Run.ID != run2.ID {
		t.Fatalf("claim replay allocated another run: %+v", replayed2)
	}
	if replayed2.Continuation == nil || replayed2.Continuation.ReviewID != review1.Review.ID {
		t.Fatalf("claim replay lost the continuation: %+v", replayed2.Continuation)
	}
	fdAssertFindings(t, "claim replay continuation", replayed2.Continuation.Findings, wantFindings1)
	if !sameJSON(t, rawClaim2, rawReplay2) {
		t.Fatalf("claim replay returned another payload:\nfirst:  %s\nreplay: %s",
			rawClaim2, rawReplay2)
	}
	if runs := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID); runs != 2 {
		t.Fatalf("runs after replay = %d, want 2", runs)
	}

	// The content and revision invariant holds after the claim as well: the
	// lifecycle token grows on the claim while the content identity and the
	// immutable review token stay the same.
	afterClaim := f.taskREST("workerA", task.ID)
	if afterClaim.Task.Instructions != task.Instructions ||
		!reflect.DeepEqual(afterClaim.Task.AcceptanceCriteria, task.AcceptanceCriteria) {
		t.Fatalf("task content changed after continuation claim: %+v", afterClaim.Task)
	}
	if afterClaim.Task.Revision != afterREST.Task.Revision+1 {
		t.Fatalf("Task.revision after continuation claim = %d, want %d",
			afterClaim.Task.Revision, afterREST.Task.Revision+1)
	}
	if afterClaim.Task.ContentRevision != review1.Review.TaskRevision {
		t.Fatalf("Task.content_revision after continuation claim = %d, want review token %d",
			afterClaim.Task.ContentRevision, review1.Review.TaskRevision)
	}

	// S-FND-17: the second task is reviewed over MCP with explicit finding
	// IDs and claimed over MCP; both transports must return the same shape.
	task2 := f.createTask("workerA", map[string]any{
		"title":               "reviewed parser over MCP",
		"instructions":        "keep the MCP parser contract",
		"acceptance_criteria": []string{"the token stream is complete over MCP"},
		"review_policy":       string(domain.ReviewPolicyRequired),
	})
	claimedMCPFirst, _ := f.claimREST("workerA", &task2.ID, "claim-mcp-1")
	completedMCP := f.completeREST("workerA", *claimedMCPFirst.Run,
		map[string]any{"outcome": "success", "summary": "ready over MCP"}, "complete-mcp-1")
	mcpFindingIDs := []string{
		"33333333-3333-4333-8333-333333333333",
		"44444444-4444-4444-8444-444444444444",
	}
	wantMCPFindings := []domain.ReviewFinding{
		{ID: domain.ReviewFindingID(mcpFindingIDs[0]), Severity: "critical",
			Path: "mcp.go", Line: 9, Body: "MCP finding one", Required: true},
		{ID: domain.ReviewFindingID(mcpFindingIDs[1]), Severity: "minor",
			Body: "MCP finding two", Required: false},
	}
	reviewMCPResult := f.reviewMCP("reviewer", task2.ID, claimedMCPFirst.Run.ID,
		completedMCP.Task.ContentRevision, "", string(domain.ReviewDecisionChangesRequested),
		"MCP summary", []map[string]any{
			fdFinding(mcpFindingIDs[0], "critical", "mcp.go", 9, "MCP finding one", true),
			fdFinding(mcpFindingIDs[1], "minor", "", 0, "MCP finding two", false),
		}, "rev-mcp-1")
	fdAssertFindings(t, "MCP review response", reviewMCPResult.Review.Findings, wantMCPFindings)
	if reviewMCPResult.Review.TaskRevision != completedMCP.Task.ContentRevision ||
		reviewMCPResult.Review.ContentRevision != completedMCP.Task.ContentRevision {
		t.Fatalf("MCP review task_revision/content_revision = %d/%d, want %d",
			reviewMCPResult.Review.TaskRevision, reviewMCPResult.Review.ContentRevision,
			completedMCP.Task.ContentRevision)
	}

	task2REST := f.taskREST("workerA", task2.ID)
	task2MCP := f.taskMCP("workerA", task2.ID)
	if !reflect.DeepEqual(task2REST.LastReview, task2MCP.LastReview) ||
		!reflect.DeepEqual(task2REST.Reviews, task2MCP.Reviews) {
		t.Fatalf("task_get parity mismatch after MCP review:\nREST: %+v\nMCP:  %+v",
			task2REST.LastReview, task2MCP.LastReview)
	}
	fdAssertFindings(t, "task_get after MCP review", task2MCP.LastReview.Findings, wantMCPFindings)

	claimed2MCP, rawClaim2MCP := f.claimMCP("workerA", &task2.ID, "claim-mcp-rework")
	if !claimed2MCP.Claimed || claimed2MCP.Run == nil || claimed2MCP.Continuation == nil {
		t.Fatalf("MCP rework claim failed: %s", rawClaim2MCP)
	}
	if claimed2MCP.Run.ContinuationOf == nil || *claimed2MCP.Run.ContinuationOf != claimedMCPFirst.Run.ID ||
		claimed2MCP.Run.ReviewID == nil || *claimed2MCP.Run.ReviewID != reviewMCPResult.Review.ID {
		t.Fatalf("MCP continuation run = %+v", claimed2MCP.Run)
	}
	if claimed2MCP.Run.TaskRevision != reviewMCPResult.Review.TaskRevision ||
		claimed2MCP.Run.TaskSnapshot.ContentRevision != reviewMCPResult.Review.TaskRevision {
		t.Fatalf("MCP continuation run content token = %d/%d, want %d",
			claimed2MCP.Run.TaskRevision, claimed2MCP.Run.TaskSnapshot.ContentRevision,
			reviewMCPResult.Review.TaskRevision)
	}
	if claimed2MCP.Continuation.Summary != "MCP summary" ||
		claimed2MCP.Continuation.TaskRevision != reviewMCPResult.Review.TaskRevision ||
		claimed2MCP.Continuation.ContentRevision != reviewMCPResult.Review.TaskRevision {
		t.Fatalf("MCP continuation = %+v", claimed2MCP.Continuation)
	}
	fdAssertFindings(t, "MCP continuation", claimed2MCP.Continuation.Findings, wantMCPFindings)
	if !strings.Contains(rawClaim2MCP, `"continuation"`) {
		t.Fatalf("MCP claim envelope lost continuation: %s", rawClaim2MCP)
	}

	// S-FND-06 / AC-FND-07: approve Run2 and finish the first task.
	completed2 := f.completeREST("workerA", run2,
		map[string]any{"outcome": "success", "summary": "parser fixed"}, "complete-cycle-2")
	approved := f.reviewREST("reviewer", task.ID, run2.ID, completed2.Task.ContentRevision,
		"", string(domain.ReviewDecisionApproved), "Принято",
		[]map[string]any{}, "rev-approve")
	if approved.Task.Status != domain.TaskStatusDone {
		t.Fatalf("status after approve = %q, want done", approved.Task.Status)
	}
	if approved.Task.Revision != 7 || approved.Task.ContentRevision != 1 {
		t.Fatalf("approved task revision/content = %d/%d, want 7/1",
			approved.Task.Revision, approved.Task.ContentRevision)
	}
	if approved.Review.TaskRevision != completed2.Task.ContentRevision ||
		approved.Review.ContentRevision != completed2.Task.ContentRevision {
		t.Fatalf("approved review task_revision/content_revision = %d/%d, want %d",
			approved.Review.TaskRevision, approved.Review.ContentRevision,
			completed2.Task.ContentRevision)
	}
	if approved.Review.Findings == nil || len(approved.Review.Findings) != 0 {
		t.Fatalf("approved findings = %#v, want empty array", approved.Review.Findings)
	}

	finalREST := f.taskREST("workerA", task.ID)
	finalMCP := f.taskMCP("workerA", task.ID)
	for name, detail := range map[string]fdTaskDetail{"REST": finalREST, "MCP": finalMCP} {
		if detail.Task.Status != domain.TaskStatusDone {
			t.Fatalf("%s status = %q, want done", name, detail.Task.Status)
		}
		if detail.LastReview == nil || detail.LastReview.Decision != domain.ReviewDecisionApproved ||
			detail.LastReview.Summary != "Принято" ||
			detail.LastReview.Findings == nil || len(detail.LastReview.Findings) != 0 {
			t.Fatalf("%s approved last_review = %+v", name, detail.LastReview)
		}
		if len(detail.Reviews) != 2 {
			t.Fatalf("%s reviews = %d, want 2", name, len(detail.Reviews))
		}
		if detail.Reviews[0].ID != approved.Review.ID ||
			detail.Reviews[1].ID != review1.Review.ID {
			t.Fatalf("%s review order = [%s %s]",
				name, detail.Reviews[0].ID, detail.Reviews[1].ID)
		}
		fdAssertFindings(t, name+" history review 1", detail.Reviews[1].Findings, wantFindings1)
	}
	if !reflect.DeepEqual(finalREST.LastReview, finalMCP.LastReview) ||
		!reflect.DeepEqual(finalREST.Reviews, finalMCP.Reviews) {
		t.Fatalf("approved task_get parity mismatch")
	}

	// N-FND-05: a done task does not hand out a continuation.
	runsBefore := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID)
	_, _, restDoneBody := f.httpError("workerA", http.MethodPost, "/v1/claims",
		map[string]any{"task_id": string(task.ID), "request_key": "claim-after-done-rest"},
		[]int{http.StatusConflict},
		string(domain.CodeTaskNotClaimable), string(domain.CodeInvalidState))
	if strings.Contains(string(restDoneBody), "Исправить парсер") ||
		strings.Contains(string(restDoneBody), "теряется токен") {
		t.Fatalf("done-task claim error leaks findings: %s", restDoneBody)
	}
	codeREST := errorCode(t, restDoneBody)
	codeMCP, mcpDoneText := f.mcpError("workerA", "task_claim", map[string]any{
		"task_id": string(task.ID), "request_key": "claim-after-done-mcp",
	}, string(domain.CodeTaskNotClaimable), string(domain.CodeInvalidState))
	if codeMCP != codeREST {
		t.Fatalf("done-task claim code parity: REST=%q MCP=%q", codeREST, codeMCP)
	}
	if strings.Contains(mcpDoneText, "Исправить парсер") || strings.Contains(mcpDoneText, "теряется токен") {
		t.Fatalf("done-task MCP error leaks findings: %s", mcpDoneText)
	}
	if runs := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID); runs != runsBefore {
		t.Fatalf("claim after approve changed runs: %d -> %d", runsBefore, runs)
	}
	if reviews := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID); reviews != 2 {
		t.Fatalf("task reviews = %d, want 2", reviews)
	}
}

// TestFindingsDeliveryGenericClaimNext covers S-FND-15 / AC-FND-15:
// claim_next returns the same continuation as an explicit claim on REST and
// MCP, and an empty queue returns no task without findings.
func TestFindingsDeliveryGenericClaimNext(t *testing.T) {
	f := newFindingsFixture(t)

	task := f.createTask("workerA", map[string]any{
		"title":         "rework first",
		"review_policy": string(domain.ReviewPolicyRequired),
		"priority":      10,
	})
	first, _ := f.claimREST("workerA", &task.ID, "claim-next-first")
	completed := f.completeREST("workerA", *first.Run,
		map[string]any{"outcome": "success"}, "complete-next-first")
	wantFindings := []domain.ReviewFinding{{
		ID: "55555555-5555-4555-8555-555555555555", Severity: "major",
		Path: "next.go", Line: 3, Body: "rework the next task", Required: true,
	}}
	review := f.reviewREST("reviewer", task.ID, first.Run.ID, completed.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "Следующая правка",
		[]map[string]any{
			fdFinding(string(wantFindings[0].ID), "major", "next.go", 3,
				wantFindings[0].Body, true),
		}, "rev-next-first")

	// A different ready task with lower priority must not mask the rework.
	other := f.createTask("workerA", map[string]any{
		"title": "lower priority task",
	})
	claimedNext, raw := f.claimREST("workerA", nil, "claim-next-rest")
	if !claimedNext.Claimed || claimedNext.Task == nil || claimedNext.Run == nil {
		t.Fatalf("REST claim_next failed: %s", raw)
	}
	if claimedNext.Task.ID != task.ID {
		t.Fatalf("claim_next chose %s, want %s", claimedNext.Task.ID, task.ID)
	}
	if claimedNext.Run.ContinuationOf == nil || *claimedNext.Run.ContinuationOf != first.Run.ID ||
		claimedNext.Run.ReviewID == nil || *claimedNext.Run.ReviewID != review.Review.ID {
		t.Fatalf("claim_next run = %+v", claimedNext.Run)
	}
	if claimedNext.Continuation == nil || claimedNext.Continuation.Summary != "Следующая правка" {
		t.Fatalf("claim_next continuation = %+v", claimedNext.Continuation)
	}
	fdAssertFindings(t, "claim_next REST", claimedNext.Continuation.Findings, wantFindings)
	otherDetail := f.taskREST("workerA", other.ID)
	if otherDetail.Task.Status != domain.TaskStatusReady || len(otherDetail.Runs) != 0 {
		t.Fatalf("claim_next mutated the other task: %+v", otherDetail.Task)
	}

	// The same generic claim over MCP returns the continuation.
	taskMCP := f.createTask("workerA", map[string]any{
		"title":         "rework over MCP",
		"review_policy": string(domain.ReviewPolicyRequired),
		"priority":      20,
	})
	firstMCP, _ := f.claimREST("workerA", &taskMCP.ID, "claim-next-mcp-first")
	completedMCP := f.completeREST("workerA", *firstMCP.Run,
		map[string]any{"outcome": "success"}, "complete-next-mcp-first")
	mcpFindings := []domain.ReviewFinding{{
		ID: "66666666-6666-4666-8666-666666666666", Severity: "minor",
		Body: "MCP rework finding", Required: false,
	}}
	reviewMCP := f.reviewMCP("reviewer", taskMCP.ID, firstMCP.Run.ID,
		completedMCP.Task.ContentRevision, "", string(domain.ReviewDecisionChangesRequested),
		"MCP next summary", []map[string]any{
			fdFinding(string(mcpFindings[0].ID), "minor", "", 0,
				mcpFindings[0].Body, false),
		}, "rev-next-mcp")
	claimedMCP, rawMCP := f.claimMCP("workerA", nil, "claim-next-mcp")
	if !claimedMCP.Claimed || claimedMCP.Task == nil || claimedMCP.Task.ID != taskMCP.ID {
		t.Fatalf("MCP claim_next failed: %s", rawMCP)
	}
	if claimedMCP.Continuation == nil ||
		claimedMCP.Continuation.ReviewID != reviewMCP.Review.ID ||
		claimedMCP.Continuation.ContinuationOf != firstMCP.Run.ID ||
		claimedMCP.Continuation.Summary != "MCP next summary" {
		t.Fatalf("MCP claim_next continuation = %+v", claimedMCP.Continuation)
	}
	fdAssertFindings(t, "claim_next MCP", claimedMCP.Continuation.Findings, mcpFindings)

	// An empty queue is not an error and never leaks findings.
	empty := newFindingsFixture(t)
	status, body := empty.doHTTP("workerA", http.MethodPost, "/v1/claims",
		map[string]any{"request_key": "claim-next-empty"})
	if status != http.StatusNoContent {
		t.Fatalf("empty claim_next status = %d, want 204: %s", status, body)
	}
	emptyResult, emptyRaw := empty.claimMCP("workerA", nil, "claim-next-empty-mcp")
	if emptyResult.Claimed || emptyResult.Continuation != nil || emptyResult.Run != nil {
		t.Fatalf("empty MCP claim_next = %s", emptyRaw)
	}
}

// TestFindingsDeliveryAssignmentPreference covers S-FND-03 and S-FND-04:
// prefer_original lets another compatible agent take the rework only after
// preferred_until, while original_only never releases the task and still
// delivers the continuation to the reviewed agent.
func TestFindingsDeliveryAssignmentPreference(t *testing.T) {
	f := newFindingsFixture(t)
	ctx := context.Background()

	task := f.createTask("workerA", map[string]any{
		"title":         "prefer original",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	first, _ := f.claimREST("workerA", &task.ID, "pref-claim-1")
	completed := f.completeREST("workerA", *first.Run,
		map[string]any{"outcome": "success"}, "pref-complete-1")
	wantFindings := []domain.ReviewFinding{{
		ID: "77777777-7777-4777-8777-777777777777", Severity: "major",
		Path: "pref.go", Line: 5, Body: "preference finding", Required: true,
	}}
	review := f.reviewREST("reviewer", task.ID, first.Run.ID, completed.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "Preference summary",
		[]map[string]any{
			fdFinding(string(wantFindings[0].ID), "major", "pref.go", 5,
				wantFindings[0].Body, true),
		}, "pref-review-1")

	// N-FND-03: before the deadline workerB is rejected without findings.
	runsBefore := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID)
	_, _, body := f.httpError("workerB", http.MethodPost, "/v1/claims", map[string]any{
		"task_id": string(task.ID), "request_key": "pref-b-early",
	}, []int{http.StatusConflict}, string(domain.CodeAssignmentRestricted))
	if strings.Contains(string(body), "Preference summary") ||
		strings.Contains(string(body), "preference finding") {
		t.Fatalf("assignment_restricted leaks findings: %s", body)
	}
	if runs := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID); runs != runsBefore {
		t.Fatalf("restricted claim created a run: %d -> %d", runsBefore, runs)
	}
	beforeExpire := f.taskREST("workerA", task.ID)
	if beforeExpire.Task.PreferredAgentID == nil ||
		*beforeExpire.Task.PreferredAgentID != first.Run.AgentID {
		t.Fatalf("preferred_agent_id = %v, want reviewed agent %s",
			beforeExpire.Task.PreferredAgentID, first.Run.AgentID)
	}

	// Simulate the deadline expiry on real PostgreSQL without touching the
	// revision or any other field.
	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE tasks SET preferred_until = now() - interval '1 second' WHERE id = $1`,
		task.ID); err != nil {
		t.Fatalf("expire preferred_until: %v", err)
	}
	afterExpire := f.taskREST("workerA", task.ID)
	if afterExpire.Task.Revision != beforeExpire.Task.Revision ||
		afterExpire.Task.ContentRevision != beforeExpire.Task.ContentRevision {
		t.Fatalf("SQL deadline update changed revisions: lifecycle %d -> %d, content %d -> %d",
			beforeExpire.Task.Revision, afterExpire.Task.Revision,
			beforeExpire.Task.ContentRevision, afterExpire.Task.ContentRevision)
	}
	claimedB, rawB := f.claimREST("workerB", &task.ID, "pref-b-late")
	if !claimedB.Claimed || claimedB.Run == nil || claimedB.Continuation == nil {
		t.Fatalf("workerB claim after deadline failed: %s", rawB)
	}
	if claimedB.Run.AgentID != f.agent("workerB").id {
		t.Fatalf("claimed by %s, want workerB", claimedB.Run.AgentID)
	}
	if claimedB.Run.ContinuationOf == nil || *claimedB.Run.ContinuationOf != first.Run.ID ||
		claimedB.Run.ReviewID == nil || *claimedB.Run.ReviewID != review.Review.ID ||
		claimedB.Run.TaskRevision != afterExpire.Task.ContentRevision ||
		claimedB.Run.TaskSnapshot.ContentRevision != afterExpire.Task.ContentRevision {
		t.Fatalf("workerB continuation run = %+v", claimedB.Run)
	}
	if claimedB.Continuation.Summary != "Preference summary" {
		t.Fatalf("workerB summary = %q", claimedB.Continuation.Summary)
	}
	fdAssertFindings(t, "workerB continuation", claimedB.Continuation.Findings, wantFindings)

	// S-FND-04 / N-FND-04: original_only blocks workerB even after the
	// deadline while workerA still receives the continuation.
	task2 := f.createTask("workerA", map[string]any{
		"title":         "original only",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	first2, _ := f.claimREST("workerA", &task2.ID, "orig-claim-1")
	completed2 := f.completeREST("workerA", *first2.Run,
		map[string]any{"outcome": "success"}, "orig-complete-1")
	review2 := f.reviewREST("reviewer", task2.ID, first2.Run.ID, completed2.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "Original only summary",
		[]map[string]any{
			fdFinding("88888888-8888-4888-8888-888888888888", "critical",
				"original.go", 11, "original only finding", true),
		}, "orig-review-1")
	current2 := f.taskREST("workerA", task2.ID)
	f.httpOK("workerA", http.MethodPatch, "/v1/tasks/"+string(task2.ID), map[string]any{
		"expected_revision": current2.Task.Revision,
		"assignment_policy": string(domain.AssignmentPolicyOriginalOnly),
	})
	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE tasks SET preferred_until = now() - interval '1 second' WHERE id = $1`,
		task2.ID); err != nil {
		t.Fatalf("expire preferred_until task2: %v", err)
	}
	runsBefore2 := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task2.ID)
	_, _, body2 := f.httpError("workerB", http.MethodPost, "/v1/claims", map[string]any{
		"task_id": string(task2.ID), "request_key": "orig-b-late",
	}, []int{http.StatusConflict}, string(domain.CodeAssignmentRestricted))
	if strings.Contains(string(body2), "original only finding") {
		t.Fatalf("original_only rejection leaks findings: %s", body2)
	}
	if runs := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task2.ID); runs != runsBefore2 {
		t.Fatalf("original_only claim created a run: %d -> %d", runsBefore2, runs)
	}
	claimedA2, rawA2 := f.claimREST("workerA", &task2.ID, "orig-a-late")
	if !claimedA2.Claimed || claimedA2.Continuation == nil {
		t.Fatalf("original agent claim failed: %s", rawA2)
	}
	if claimedA2.Continuation.ReviewID != review2.Review.ID ||
		claimedA2.Continuation.ContinuationOf != first2.Run.ID {
		t.Fatalf("original agent continuation = %+v", claimedA2.Continuation)
	}
	fdAssertFindings(t, "original agent continuation", claimedA2.Continuation.Findings,
		[]domain.ReviewFinding{{
			ID: "88888888-8888-4888-8888-888888888888", Severity: "critical",
			Path: "original.go", Line: 11, Body: "original only finding", Required: true,
		}})
}

// TestFindingsDeliveryGitHandoff covers S-FND-05 and S-FND-16: the old run
// handoff keeps its review/findings, the new claim keeps base_commit at the
// previous head and allocates a fresh result ref, and a second cycle keeps
// the history of both runs.
func TestFindingsDeliveryGitHandoff(t *testing.T) {
	f := newFindingsFixture(t)
	ctx := context.Background()

	profileID := domain.NewGitProfileID()
	if _, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO project_git_profiles (id, project_id, name, source_remote,
		    result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, 'findings-profile', 'git@example.com:src.git',
		    'git@example.com:res.git', 'main', 'refs/heads/taskmesh/', ARRAY['example.com'])`,
		profileID, f.projectA); err != nil {
		t.Fatalf("insert profile: %v", err)
	}

	task := f.createTask("workerA", map[string]any{
		"title":               "git reviewed",
		"instructions":        "keep the git contract",
		"acceptance_criteria": []string{"the handoff stays complete"},
		"review_policy":       string(domain.ReviewPolicyRequired),
		"git_profile_id":      string(profileID),
		"base_commit":         fdBaseCommit,
	})

	claimed1, _ := f.claimREST("workerA", &task.ID, "git-claim-1")
	if claimed1.Run == nil || claimed1.Handoff == nil {
		t.Fatalf("Git claim has no handoff: %+v", claimed1)
	}
	run1 := *claimed1.Run
	ref1 := claimed1.Handoff.ResultRef
	if claimed1.Handoff.BaseCommit != fdBaseCommit {
		t.Fatalf("base_commit = %q, want %q", claimed1.Handoff.BaseCommit, fdBaseCommit)
	}
	if !strings.Contains(ref1, string(task.ID)) || !strings.Contains(ref1, string(run1.ID)) {
		t.Fatalf("result_ref %q does not name task %s and run %s", ref1, task.ID, run1.ID)
	}

	completeGit := func(run domain.Run, handoff *domain.GitHandoff, head, key string) fdTerminalResult {
		t.Helper()
		return f.completeREST("workerA", run, map[string]any{
			"outcome": "success",
			"git": map[string]any{
				"kind":           "git",
				"delivery":       string(domain.GitDeliveryRemote),
				"git_profile_id": string(profileID),
				"base_commit":    handoff.BaseCommit,
				"head_commit":    head,
				"result_ref":     handoff.ResultRef,
				"target_branch":  "main",
				"verification":   string(domain.VerificationSelfReported),
			},
		}, key)
	}
	completed1 := completeGit(run1, claimed1.Handoff, fdHeadH1, "git-complete-1")

	findings1 := []domain.ReviewFinding{{
		ID: "99999999-9999-4999-8999-999999999999", Severity: "major",
		Path: "git.go", Line: 17, Body: "git finding one", Required: true,
	}}
	review1 := f.reviewREST("reviewer", task.ID, run1.ID, completed1.Task.ContentRevision,
		fdHeadH1, string(domain.ReviewDecisionChangesRequested), "Git review one",
		[]map[string]any{
			fdFinding(string(findings1[0].ID), "major", "git.go", 17,
				findings1[0].Body, true),
		}, "git-review-1")

	// S-FND-05 step 1: old run handoff on both transports.
	handoff1REST := f.handoffREST("workerA", run1.ID)
	handoff1MCP := f.handoffMCP("workerA", run1.ID)
	for name, handoff := range map[string]githandoff.ReviewerHandoff{
		"REST": handoff1REST, "MCP": handoff1MCP,
	} {
		if !handoff.GitAvailable || handoff.Profile == nil || handoff.Handoff == nil {
			t.Fatalf("%s Run1 handoff lost Git data: %+v", name, handoff)
		}
		if handoff.Handoff.ResultRef != ref1 {
			t.Fatalf("%s Run1 result_ref = %q, want %q", name, handoff.Handoff.ResultRef, ref1)
		}
		if handoff.HeadCommit == nil || *handoff.HeadCommit != fdHeadH1 {
			t.Fatalf("%s Run1 head_commit = %v, want %s", name, handoff.HeadCommit, fdHeadH1)
		}
		if handoff.Review == nil || handoff.Review.ID != review1.Review.ID ||
			handoff.Review.Decision != domain.ReviewDecisionChangesRequested {
			t.Fatalf("%s Run1 review = %+v", name, handoff.Review)
		}
		if handoff.ReviewID == nil || *handoff.ReviewID != review1.Review.ID {
			t.Fatalf("%s Run1 review_id = %v", name, handoff.ReviewID)
		}
		if handoff.Summary == nil || *handoff.Summary != "Git review one" {
			t.Fatalf("%s Run1 summary = %v", name, handoff.Summary)
		}
		fdAssertFindings(t, name+" Run1 handoff", handoff.Findings, findings1)
		if handoff.ContinuationOf != nil {
			t.Fatalf("%s Run1 continuation_of = %v, want nil", name, handoff.ContinuationOf)
		}
	}
	if !reflect.DeepEqual(handoff1REST, handoff1MCP) {
		t.Fatalf("Git handoff parity mismatch:\nREST: %+v\nMCP:  %+v", handoff1REST, handoff1MCP)
	}

	// S-FND-05 step 2/3: rework claim preserves the Git handoff contract.
	claimed2, _ := f.claimREST("workerA", &task.ID, "git-claim-2")
	if !claimed2.Claimed || claimed2.Run == nil || claimed2.Handoff == nil ||
		claimed2.Continuation == nil {
		t.Fatalf("Git rework claim failed: %+v", claimed2)
	}
	run2 := *claimed2.Run
	if run2.ContinuationOf == nil || *run2.ContinuationOf != run1.ID ||
		run2.ReviewID == nil || *run2.ReviewID != review1.Review.ID {
		t.Fatalf("Git continuation run = %+v", run2)
	}
	if claimed2.Handoff.BaseCommit != fdHeadH1 {
		t.Fatalf("new handoff base_commit = %q, want reviewed head %q",
			claimed2.Handoff.BaseCommit, fdHeadH1)
	}
	ref2 := claimed2.Handoff.ResultRef
	if ref2 == ref1 {
		t.Fatalf("new handoff reused result_ref %q", ref1)
	}
	if !strings.Contains(ref2, string(task.ID)) || !strings.Contains(ref2, string(run2.ID)) {
		t.Fatalf("new result_ref %q does not name task %s and run %s", ref2, task.ID, run2.ID)
	}
	if claimed2.Handoff.GitProfileID != profileID {
		t.Fatalf("new handoff profile = %q, want %q", claimed2.Handoff.GitProfileID, profileID)
	}
	if claimed2.Continuation.HeadCommit == nil ||
		*claimed2.Continuation.HeadCommit != fdHeadH1 ||
		claimed2.Continuation.TaskRevision != review1.Review.TaskRevision ||
		claimed2.Continuation.ContentRevision != review1.Review.TaskRevision ||
		claimed2.Continuation.Summary != "Git review one" {
		t.Fatalf("Git continuation block = %+v", claimed2.Continuation)
	}
	fdAssertFindings(t, "Git continuation", claimed2.Continuation.Findings, findings1)

	// S-FND-05 step 4: the old run handoff did not mutate.
	handoff1Again := f.handoffREST("workerA", run1.ID)
	if handoff1Again.Handoff == nil || handoff1Again.Handoff.ResultRef != ref1 {
		t.Fatalf("old handoff changed after the new claim: %+v", handoff1Again.Handoff)
	}
	if handoff1Again.Review == nil || handoff1Again.Review.ID != review1.Review.ID {
		t.Fatalf("old handoff review changed after the new claim")
	}
	fdAssertFindings(t, "old handoff after claim", handoff1Again.Findings, findings1)

	// S-FND-16: complete Run2 with H2, review it, and keep both histories.
	completed2 := completeGit(run2, claimed2.Handoff, fdHeadH2, "git-complete-2")
	findings2 := []domain.ReviewFinding{{
		ID: "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa", Severity: "minor",
		Path: "git.go", Line: 23, Body: "git finding two", Required: false,
	}}
	review2 := f.reviewREST("reviewer", task.ID, run2.ID, completed2.Task.ContentRevision,
		fdHeadH2, string(domain.ReviewDecisionChangesRequested), "Git review two",
		[]map[string]any{
			fdFinding(string(findings2[0].ID), "minor", "git.go", 23,
				findings2[0].Body, false),
		}, "git-review-2")

	old1 := f.handoffREST("workerA", run1.ID)
	if old1.Review == nil || old1.Review.ID != review1.Review.ID ||
		old1.HeadCommit == nil || *old1.HeadCommit != fdHeadH1 {
		t.Fatalf("Run1 handoff after cycle 2 = %+v", old1)
	}
	fdAssertFindings(t, "Run1 handoff cycle 2", old1.Findings, findings1)

	handoff2REST := f.handoffREST("workerA", run2.ID)
	handoff2MCP := f.handoffMCP("workerA", run2.ID)
	for name, handoff := range map[string]githandoff.ReviewerHandoff{
		"REST": handoff2REST, "MCP": handoff2MCP,
	} {
		if handoff.HeadCommit == nil || *handoff.HeadCommit != fdHeadH2 {
			t.Fatalf("%s Run2 head_commit = %v, want %s", name, handoff.HeadCommit, fdHeadH2)
		}
		if handoff.Handoff == nil || handoff.Handoff.ResultRef != ref2 {
			t.Fatalf("%s Run2 handoff result_ref = %+v, want %s", name, handoff.Handoff, ref2)
		}
		if handoff.ContinuationOf == nil || *handoff.ContinuationOf != run1.ID {
			t.Fatalf("%s Run2 continuation_of = %v, want %s", name, handoff.ContinuationOf, run1.ID)
		}
		if handoff.Review == nil || handoff.Review.ID != review2.Review.ID {
			t.Fatalf("%s Run2 review = %+v", name, handoff.Review)
		}
		fdAssertFindings(t, name+" Run2 handoff", handoff.Findings, findings2)
	}
	if !reflect.DeepEqual(handoff2REST, handoff2MCP) {
		t.Fatalf("Run2 handoff parity mismatch")
	}

	claimed3, _ := f.claimREST("workerA", &task.ID, "git-claim-3")
	if !claimed3.Claimed || claimed3.Run == nil || claimed3.Handoff == nil ||
		claimed3.Continuation == nil {
		t.Fatalf("third Git claim failed: %+v", claimed3)
	}
	run3 := *claimed3.Run
	if run3.ContinuationOf == nil || *run3.ContinuationOf != run2.ID ||
		run3.ReviewID == nil || *run3.ReviewID != review2.Review.ID {
		t.Fatalf("Run3 continuation = %+v", run3)
	}
	if claimed3.Handoff.BaseCommit != fdHeadH2 ||
		claimed3.Handoff.ResultRef == ref2 || claimed3.Handoff.ResultRef == ref1 {
		t.Fatalf("Run3 handoff = %+v, want base %s and a fresh ref", claimed3.Handoff, fdHeadH2)
	}
	if claimed3.Continuation.HeadCommit == nil ||
		*claimed3.Continuation.HeadCommit != fdHeadH2 ||
		claimed3.Continuation.Summary != "Git review two" {
		t.Fatalf("Run3 continuation = %+v", claimed3.Continuation)
	}
	fdAssertFindings(t, "Run3 continuation", claimed3.Continuation.Findings, findings2)

	final := f.taskREST("workerA", task.ID)
	if final.LastReview == nil || final.LastReview.ID != review2.Review.ID ||
		final.LastReview.Summary != "Git review two" {
		t.Fatalf("task last_review after cycle 2 = %+v", final.LastReview)
	}
	if len(final.Reviews) != 2 ||
		final.Reviews[0].ID != review2.Review.ID ||
		final.Reviews[1].ID != review1.Review.ID {
		t.Fatalf("task review history = %+v", final.Reviews)
	}
	if final.Task.Instructions != task.Instructions ||
		!reflect.DeepEqual(final.Task.AcceptanceCriteria, task.AcceptanceCriteria) {
		t.Fatalf("Git task content changed across rework: %+v", final.Task)
	}
}

// TestFindingsDeliveryEventsRESTAndMCP covers FIND-005 and ACC-030:
// task.reviewed submits with phase=submitted and no review, then carries
// phase=decision with summary and findings, with REST/MCP parity.
func TestFindingsDeliveryEventsRESTAndMCP(t *testing.T) {
	f := newFindingsFixture(t)

	task := f.createTask("workerA", map[string]any{
		"title":         "events task",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	first, _ := f.claimREST("workerA", &task.ID, "events-claim-1")
	completed := f.completeREST("workerA", *first.Run,
		map[string]any{"outcome": "success", "summary": "work done"}, "events-complete-1")

	findSubmitted := func(events []fdEvent) map[string]any {
		t.Helper()
		var found []map[string]any
		for _, event := range events {
			if event.Type != "task.reviewed" {
				continue
			}
			if event.Data["phase"] == "submitted" {
				found = append(found, event.Data)
			}
		}
		if len(found) != 1 {
			t.Fatalf("submitted task.reviewed events = %d, want 1: %+v", len(found), events)
		}
		return found[0]
	}

	beforeREST := f.eventsREST("workerA", task.ID)
	beforeMCP := f.eventsMCP("workerA", task.ID)
	if !reflect.DeepEqual(beforeREST, beforeMCP) {
		t.Fatalf("event_list REST/MCP parity mismatch before review:\nREST: %+v\nMCP:  %+v",
			beforeREST, beforeMCP)
	}
	submitted := findSubmitted(beforeREST)
	if submitted["task_id"] != string(task.ID) {
		t.Fatalf("submitted task_id = %v", submitted["task_id"])
	}
	if submitted["review_id"] != nil || submitted["decision"] != nil {
		t.Fatalf("submitted review fields must be null: %v", submitted)
	}
	if submitted["task_revision"] != nil || submitted["head_commit"] != nil {
		t.Fatalf("submitted revision/head must be null: %v", submitted)
	}
	if submitted["summary"] != "work done" {
		t.Fatalf("submitted summary = %v, want the result summary", submitted["summary"])
	}
	if findings, ok := submitted["findings"].([]any); !ok || len(findings) != 0 {
		t.Fatalf("submitted findings = %v, want empty array", submitted["findings"])
	}

	findings := []domain.ReviewFinding{{
		ID: "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb", Severity: "major",
		Path: "events.go", Line: 31, Body: "event finding", Required: true,
	}}
	review := f.reviewREST("reviewer", task.ID, first.Run.ID, completed.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "Event summary",
		[]map[string]any{
			fdFinding(string(findings[0].ID), "major", "events.go", 31,
				findings[0].Body, true),
		}, "events-review-1")

	afterREST := f.eventsREST("workerA", task.ID)
	afterMCP := f.eventsMCP("workerA", task.ID)
	if !reflect.DeepEqual(afterREST, afterMCP) {
		t.Fatalf("event_list REST/MCP parity mismatch after review:\nREST: %+v\nMCP:  %+v",
			afterREST, afterMCP)
	}
	findSubmitted(afterREST) // the submitted event remains readable

	var decision map[string]any
	for _, event := range afterREST {
		if event.Type == "task.reviewed" && event.Data["phase"] == "decision" {
			decision = event.Data
		}
	}
	if decision == nil {
		t.Fatalf("no decision task.reviewed event: %+v", afterREST)
	}
	if decision["review_id"] != string(review.Review.ID) ||
		decision["task_id"] != string(task.ID) ||
		decision["decision"] != string(domain.ReviewDecisionChangesRequested) ||
		decision["summary"] != "Event summary" {
		t.Fatalf("decision event = %v", decision)
	}
	if decision["task_revision"] != float64(review.Review.TaskRevision) {
		t.Fatalf("decision task_revision = %v, want %d",
			decision["task_revision"], review.Review.TaskRevision)
	}
	if decision["content_revision"] != float64(review.Review.TaskRevision) {
		t.Fatalf("decision content_revision = %v, want %d",
			decision["content_revision"], review.Review.TaskRevision)
	}
	if decision["head_commit"] != review.Review.HeadCommit {
		t.Fatalf("decision head_commit = %v, want %q",
			decision["head_commit"], review.Review.HeadCommit)
	}
	rawFindings, ok := decision["findings"].([]any)
	if !ok || len(rawFindings) != 1 {
		t.Fatalf("decision findings = %v", decision["findings"])
	}
	firstFinding, ok := rawFindings[0].(map[string]any)
	if !ok ||
		firstFinding["id"] != string(findings[0].ID) ||
		firstFinding["severity"] != "major" ||
		firstFinding["path"] != "events.go" ||
		firstFinding["line"] != float64(31) ||
		firstFinding["body"] != "event finding" ||
		firstFinding["required"] != true {
		t.Fatalf("decision finding = %v", rawFindings[0])
	}
}

// TestFindingsDeliveryEmptyAndFindingShape covers S-FND-14: empty findings
// are JSON arrays, and findings with missing optional fields keep a stable
// shape on both transports.
func TestFindingsDeliveryEmptyAndFindingShape(t *testing.T) {
	f := newFindingsFixture(t)

	emptyTask := f.createTask("workerA", map[string]any{
		"title":         "empty findings",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	first, _ := f.claimREST("workerA", &emptyTask.ID, "empty-claim-1")
	completed := f.completeREST("workerA", *first.Run,
		map[string]any{"outcome": "success"}, "empty-complete-1")
	f.reviewREST("reviewer", emptyTask.ID, first.Run.ID, completed.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "",
		[]map[string]any{}, "empty-review-1")
	detailREST := f.taskREST("workerA", emptyTask.ID)
	detailMCP := f.taskMCP("workerA", emptyTask.ID)
	for name, detail := range map[string]fdTaskDetail{"REST": detailREST, "MCP": detailMCP} {
		if detail.LastReview == nil || detail.LastReview.Findings == nil ||
			len(detail.LastReview.Findings) != 0 {
			t.Fatalf("%s empty last_review findings = %#v, want []", name, detail.LastReview)
		}
		if detail.LastReview.Summary != "" {
			t.Fatalf("%s empty summary = %q", name, detail.LastReview.Summary)
		}
	}
	// The raw JSON must carry [] rather than null/omitted.
	raw := f.httpOK("workerA", http.MethodGet, "/v1/tasks/"+string(emptyTask.ID), nil)
	var generic struct {
		LastReview map[string]json.RawMessage `json:"last_review"`
	}
	fdDecode(t, raw, &generic)
	if string(generic.LastReview["findings"]) != "[]" {
		t.Fatalf("empty findings JSON = %s, want []", generic.LastReview["findings"])
	}
	claimEmpty, _ := f.claimREST("workerA", &emptyTask.ID, "empty-claim-2")
	if claimEmpty.Continuation == nil || claimEmpty.Continuation.Findings == nil ||
		len(claimEmpty.Continuation.Findings) != 0 {
		t.Fatalf("empty continuation findings = %#v, want []", claimEmpty.Continuation)
	}

	// Three findings, one without path/line and one with an unusual severity.
	shapeTask := f.createTask("workerA", map[string]any{
		"title":         "finding shape",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	shapeFirst, _ := f.claimREST("workerA", &shapeTask.ID, "shape-claim-1")
	shapeCompleted := f.completeREST("workerA", *shapeFirst.Run,
		map[string]any{"outcome": "success"}, "shape-complete-1")
	wantShape := []domain.ReviewFinding{
		{ID: "cccccccc-cccc-4ccc-8ccc-cccccccccccc", Severity: "critical",
			Body: "critical without path", Required: false},
		{ID: "dddddddd-dddd-4ddd-8ddd-dddddddddddd", Severity: "minor",
			Path: "shape.go", Line: 7, Body: "with location", Required: true},
		{ID: "eeeeeeee-eeee-4eee-8eee-eeeeeeeeeeee", Severity: "major",
			Path: "shape.go", Line: 0, Body: "path only", Required: false},
	}
	f.reviewMCP("reviewer", shapeTask.ID, shapeFirst.Run.ID, shapeCompleted.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "Shape summary",
		[]map[string]any{
			fdFinding(string(wantShape[0].ID), "critical", "", 0, wantShape[0].Body, false),
			fdFinding(string(wantShape[1].ID), "minor", "shape.go", 7, wantShape[1].Body, true),
			fdFinding(string(wantShape[2].ID), "major", "shape.go", 0, wantShape[2].Body, false),
		}, "shape-review-1")
	shapeREST := f.taskREST("workerA", shapeTask.ID)
	shapeREST2 := f.taskREST("workerA", shapeTask.ID)
	shapeMCP := f.taskMCP("workerA", shapeTask.ID)
	for name, detail := range map[string]fdTaskDetail{
		"REST": shapeREST, "REST again": shapeREST2, "MCP": shapeMCP,
	} {
		fdAssertFindings(t, name+" shape", detail.LastReview.Findings, wantShape)
	}
	if !reflect.DeepEqual(shapeREST.LastReview, shapeREST2.LastReview) ||
		!reflect.DeepEqual(shapeREST.LastReview, shapeMCP.LastReview) {
		t.Fatalf("shape reads are not stable/parity:\nfirst: %+v\nagain: %+v\nMCP:   %+v",
			shapeREST.LastReview, shapeREST2.LastReview, shapeMCP.LastReview)
	}
	shapeClaim, _ := f.claimMCP("workerA", &shapeTask.ID, "shape-claim-2")
	if shapeClaim.Continuation == nil {
		t.Fatalf("shape claim has no continuation: %+v", shapeClaim)
	}
	fdAssertFindings(t, "shape continuation", shapeClaim.Continuation.Findings, wantShape)
}

// TestFindingsDeliveryMultipleCycles covers S-FND-07 / AC-FND-08: the
// latest changes_requested wins in task_get and continuation, the previous
// review and findings stay immutable in history, and the cycle performed by
// another agent moves the preference to that agent.
func TestFindingsDeliveryMultipleCycles(t *testing.T) {
	f := newFindingsFixture(t)
	ctx := context.Background()

	task := f.createTask("workerA", map[string]any{
		"title":               "multiple cycles",
		"instructions":        "keep requirements stable",
		"acceptance_criteria": []string{"history stays intact"},
		"review_policy":       string(domain.ReviewPolicyRequired),
	})
	first, _ := f.claimREST("workerA", &task.ID, "cycle-claim-1")
	firstRun := *first.Run
	completed1 := f.completeREST("workerA", firstRun,
		map[string]any{"outcome": "success"}, "cycle-complete-1")
	findings1 := []domain.ReviewFinding{{
		ID: "11111111-aaaa-4aaa-8aaa-111111111111", Severity: "major",
		Path: "cycle.go", Line: 4, Body: "cycle one finding", Required: true,
	}}
	review1 := f.reviewREST("reviewer", task.ID, firstRun.ID, completed1.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "Cycle one summary",
		[]map[string]any{
			fdFinding(string(findings1[0].ID), "major", "cycle.go", 4,
				findings1[0].Body, true),
		}, "cycle-review-1")

	// Expire the preference window so workerB performs the rework (Run2).
	if _, err := f.harness.Pool.Exec(ctx,
		`UPDATE tasks SET preferred_until = now() - interval '1 second' WHERE id = $1`,
		task.ID); err != nil {
		t.Fatalf("expire preferred_until: %v", err)
	}
	second, _ := f.claimREST("workerB", &task.ID, "cycle-claim-2")
	if !second.Claimed || second.Continuation == nil || second.Continuation.ReviewID != review1.Review.ID {
		t.Fatalf("cycle 1 rework claim failed: %+v", second)
	}
	run2 := *second.Run
	if run2.AgentID != f.agent("workerB").id {
		t.Fatalf("Run2 agent = %s, want workerB", run2.AgentID)
	}
	completed2 := f.completeREST("workerB", run2,
		map[string]any{"outcome": "success"}, "cycle-complete-2")
	findings2 := []domain.ReviewFinding{
		{ID: "22222222-aaaa-4aaa-8aaa-222222222222", Severity: "critical",
			Path: "cycle.go", Line: 8, Body: "cycle two finding one", Required: true},
		{ID: "33333333-aaaa-4aaa-8aaa-333333333333", Severity: "minor",
			Path: "cycle.go", Line: 0, Body: "cycle two finding two", Required: false},
	}
	review2 := f.reviewREST("reviewer", task.ID, run2.ID, completed2.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), "Cycle two summary",
		[]map[string]any{
			fdFinding(string(findings2[0].ID), "critical", "cycle.go", 8,
				findings2[0].Body, true),
			fdFinding(string(findings2[1].ID), "minor", "cycle.go", 0,
				findings2[1].Body, false),
		}, "cycle-review-2")

	// The latest review is the active rework and the preferred agent moved
	// to the agent of Run2 (workerB).
	afterReview2 := f.taskREST("workerA", task.ID)
	if afterReview2.LastReview == nil || afterReview2.LastReview.ID != review2.Review.ID ||
		afterReview2.LastReview.Summary != "Cycle two summary" {
		t.Fatalf("last_review after cycle 2 = %+v", afterReview2.LastReview)
	}
	fdAssertFindings(t, "last_review after cycle 2", afterReview2.LastReview.Findings, findings2)
	if afterReview2.Task.PreferredAgentID == nil ||
		*afterReview2.Task.PreferredAgentID != f.agent("workerB").id {
		t.Fatalf("preferred_agent_id = %v, want workerB %s",
			afterReview2.Task.PreferredAgentID, f.agent("workerB").id)
	}

	third, _ := f.claimREST("workerB", &task.ID, "cycle-claim-3")
	if !third.Claimed || third.Run == nil || third.Continuation == nil {
		t.Fatalf("cycle 2 rework claim failed: %+v", third)
	}
	run3 := *third.Run
	if run3.ContinuationOf == nil || *run3.ContinuationOf != run2.ID ||
		run3.ReviewID == nil || *run3.ReviewID != review2.Review.ID {
		t.Fatalf("Run3 continuation = %+v", run3)
	}
	if third.Continuation.Summary != "Cycle two summary" ||
		third.Continuation.ReviewID != review2.Review.ID ||
		third.Continuation.ContinuationOf != run2.ID ||
		third.Continuation.TaskRevision != review2.Review.TaskRevision ||
		third.Continuation.ContentRevision != review2.Review.TaskRevision {
		t.Fatalf("Run3 continuation block = %+v", third.Continuation)
	}
	fdAssertFindings(t, "Run3 continuation", third.Continuation.Findings, findings2)
	for _, stale := range third.Continuation.Findings {
		if stale.ID == findings1[0].ID {
			t.Fatalf("Run3 continuation contains the old cycle finding: %+v", stale)
		}
	}

	// Both reviews and their findings are preserved in history.
	finalREST := f.taskREST("workerA", task.ID)
	finalMCP := f.taskMCP("workerA", task.ID)
	for name, detail := range map[string]fdTaskDetail{"REST": finalREST, "MCP": finalMCP} {
		if len(detail.Reviews) != 2 {
			t.Fatalf("%s reviews = %d, want 2", name, len(detail.Reviews))
		}
		if detail.Reviews[0].ID != review2.Review.ID ||
			detail.Reviews[1].ID != review1.Review.ID {
			t.Fatalf("%s history order = [%s %s]",
				name, detail.Reviews[0].ID, detail.Reviews[1].ID)
		}
		if detail.Reviews[1].Summary != "Cycle one summary" {
			t.Fatalf("%s old review summary changed: %q", name, detail.Reviews[1].Summary)
		}
		fdAssertFindings(t, name+" history cycle 1", detail.Reviews[1].Findings, findings1)
		fdAssertFindings(t, name+" history cycle 2", detail.Reviews[0].Findings, findings2)
		if detail.LastReview == nil || detail.LastReview.ID != review2.Review.ID {
			t.Fatalf("%s last_review = %+v", name, detail.LastReview)
		}
	}
	if !reflect.DeepEqual(finalREST.Reviews, finalMCP.Reviews) {
		t.Fatalf("history parity mismatch between REST and MCP")
	}
	if finalREST.Task.Instructions != task.Instructions ||
		!reflect.DeepEqual(finalREST.Task.AcceptanceCriteria, task.AcceptanceCriteria) {
		t.Fatalf("task content changed across cycles: %+v", finalREST.Task)
	}
	if !reflect.DeepEqual(fdSnapshotContent(firstRun.TaskSnapshot),
		fdSnapshotContent(run3.TaskSnapshot)) {
		t.Fatalf("snapshot content changed across cycles: %+v vs %+v",
			firstRun.TaskSnapshot, run3.TaskSnapshot)
	}
	if reviews := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID); reviews != 2 {
		t.Fatalf("stored reviews = %d, want 2", reviews)
	}
	findingsCount := f.count(`SELECT count(*) FROM review_findings f
		JOIN task_reviews r ON r.id = f.review_id WHERE r.task_id = $1`, task.ID)
	if findingsCount != 3 {
		t.Fatalf("stored findings = %d, want 3", findingsCount)
	}

	// Each reviewed run keeps the review of its own cycle through the
	// handoff read model too.
	handoff1 := f.handoffREST("workerA", firstRun.ID)
	if handoff1.Review == nil || handoff1.Review.ID != review1.Review.ID {
		t.Fatalf("Run1 handoff review = %+v", handoff1.Review)
	}
	fdAssertFindings(t, "Run1 handoff history", handoff1.Findings, findings1)
	handoff2 := f.handoffREST("workerA", run2.ID)
	if handoff2.Review == nil || handoff2.Review.ID != review2.Review.ID {
		t.Fatalf("Run2 handoff review = %+v", handoff2.Review)
	}
	fdAssertFindings(t, "Run2 handoff history", handoff2.Findings, findings2)
}

// TestFindingsDeliveryAuthorization covers S-FND-10, N-FND-01, N-FND-02,
// N-FND-07, N-FND-10 and N-FND-11: findings require tasks:read and project
// membership on every read point, and authorization errors never leak text.
func TestFindingsDeliveryAuthorization(t *testing.T) {
	f := newFindingsFixture(t)
	const secretSummary = "SUMMARY-DO-NOT-LEAK"
	const secretBody = "BODY-DO-NOT-LEAK"

	task := f.createTask("workerA", map[string]any{
		"title":               "protected task",
		"instructions":        "protect findings",
		"acceptance_criteria": []string{"findings stay private"},
		"review_policy":       string(domain.ReviewPolicyRequired),
	})
	first, _ := f.claimREST("workerA", &task.ID, "auth-claim-1")
	completed := f.completeREST("workerA", *first.Run,
		map[string]any{"outcome": "success"}, "auth-complete-1")
	review := f.reviewREST("reviewer", task.ID, first.Run.ID, completed.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), secretSummary,
		[]map[string]any{
			fdFinding("ffffffff-ffff-4fff-8fff-ffffffffffff", "major",
				"auth.go", 13, secretBody, true),
		}, "auth-review-1")

	leakFree := func(t *testing.T, label string, data []byte) {
		t.Helper()
		text := string(data)
		if strings.Contains(text, secretSummary) || strings.Contains(text, secretBody) {
			t.Fatalf("%s leaked findings: %s", label, text)
		}
	}

	// N-FND-01 / S-FND-10: another project cannot read the task, claim it,
	// read its handoff or its events.
	_, _, body := f.httpError("foreign", http.MethodGet,
		"/v1/tasks/"+string(task.ID), nil, []int{http.StatusForbidden},
		string(domain.CodeProjectForbidden))
	leakFree(t, "REST foreign task_get", body)
	_, mcpText := f.mcpError("foreign", "task_get",
		map[string]any{"task_id": string(task.ID)}, string(domain.CodeProjectForbidden))
	leakFree(t, "MCP foreign task_get", []byte(mcpText))

	runsBefore := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID)
	_, _, body = f.httpError("foreign", http.MethodPost, "/v1/claims", map[string]any{
		"task_id": string(task.ID), "request_key": "foreign-claim-rest",
	}, []int{http.StatusForbidden}, string(domain.CodeProjectForbidden))
	leakFree(t, "REST foreign claim", body)
	_, mcpText = f.mcpError("foreign", "task_claim", map[string]any{
		"task_id": string(task.ID), "request_key": "foreign-claim-mcp",
	}, string(domain.CodeProjectForbidden))
	leakFree(t, "MCP foreign claim", []byte(mcpText))
	if runs := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID); runs != runsBefore {
		t.Fatalf("foreign claim created a run: %d -> %d", runsBefore, runs)
	}

	_, _, body = f.httpError("foreign", http.MethodGet,
		fmt.Sprintf("/v1/runs/%s/git-handoff", first.Run.ID), nil,
		[]int{http.StatusForbidden}, string(domain.CodeProjectForbidden))
	leakFree(t, "REST foreign handoff", body)
	_, mcpText = f.mcpError("foreign", "run_git_handoff_get",
		map[string]any{"run_id": string(first.Run.ID)}, string(domain.CodeProjectForbidden))
	leakFree(t, "MCP foreign handoff", []byte(mcpText))

	_, _, body = f.httpError("foreign", http.MethodGet,
		"/v1/events?task_id="+string(task.ID), nil,
		[]int{http.StatusForbidden}, string(domain.CodeProjectForbidden))
	leakFree(t, "REST foreign events", body)
	_, mcpText = f.mcpError("foreign", "event_list",
		map[string]any{"task_id": string(task.ID)}, string(domain.CodeProjectForbidden))
	leakFree(t, "MCP foreign events", []byte(mcpText))

	// N-FND-02: a member without tasks:read cannot read the task, events,
	// handoff or the continuation findings (FIND-009, ACC-033).
	_, _, body = f.httpError("noRead", http.MethodGet,
		"/v1/tasks/"+string(task.ID), nil, []int{http.StatusForbidden},
		string(domain.CodeForbidden))
	leakFree(t, "REST noRead task_get", body)
	_, mcpText = f.mcpError("noRead", "task_get",
		map[string]any{"task_id": string(task.ID)}, string(domain.CodeForbidden))
	leakFree(t, "MCP noRead task_get", []byte(mcpText))

	_, _, body = f.httpError("noRead", http.MethodGet,
		"/v1/events?task_id="+string(task.ID), nil, []int{http.StatusForbidden},
		string(domain.CodeForbidden))
	leakFree(t, "REST noRead events", body)
	_, mcpText = f.mcpError("noRead", "event_list",
		map[string]any{"task_id": string(task.ID)}, string(domain.CodeForbidden))
	leakFree(t, "MCP noRead events", []byte(mcpText))

	_, _, body = f.httpError("noRead", http.MethodGet,
		fmt.Sprintf("/v1/runs/%s/git-handoff", first.Run.ID), nil,
		[]int{http.StatusForbidden}, string(domain.CodeForbidden))
	leakFree(t, "REST noRead handoff", body)
	_, mcpText = f.mcpError("noRead", "run_git_handoff_get",
		map[string]any{"run_id": string(first.Run.ID)}, string(domain.CodeForbidden))
	leakFree(t, "MCP noRead handoff", []byte(mcpText))

	// A claim without tasks:read may allocate the run, but the continuation
	// block with findings is withheld (FIND-009, ACC-033; coordinator
	// decision). Expire the preference window so the claim reaches the
	// findings check instead of assignment_restricted.
	if _, err := f.harness.Pool.Exec(context.Background(),
		`UPDATE tasks SET preferred_until = now() - interval '1 second' WHERE id = $1`,
		task.ID); err != nil {
		t.Fatalf("expire preferred_until: %v", err)
	}
	runsBefore = f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID)
	status, body := f.doHTTP("noRead", http.MethodPost, "/v1/claims", map[string]any{
		"task_id": string(task.ID), "request_key": "no-read-claim-rest",
	})
	if status != http.StatusOK {
		t.Fatalf("REST noRead claim: status %d, want 200: %s", status, body)
	}
	var withheldREST fdClaimResult
	fdDecode(t, body, &withheldREST)
	if !withheldREST.Claimed || withheldREST.Run == nil {
		t.Fatalf("REST noRead claim = %s", body)
	}
	if withheldREST.Continuation != nil {
		t.Fatalf("REST noRead claim disclosed continuation findings: %s", body)
	}
	leakFree(t, "REST noRead claim", body)
	if strings.Contains(string(body), `"continuation"`) {
		t.Fatalf("REST noRead claim carries a continuation key: %s", body)
	}
	if runs := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, task.ID); runs != runsBefore+1 {
		t.Fatalf("noRead claim runs = %d, want %d", runs, runsBefore+1)
	}

	// The same withholding over MCP on a second task in the same state.
	taskNoRead := f.createTask("workerA", map[string]any{
		"title":               "withheld MCP task",
		"instructions":        "withhold findings",
		"acceptance_criteria": []string{"no findings leak"},
		"review_policy":       string(domain.ReviewPolicyRequired),
	})
	firstNoRead, _ := f.claimREST("workerA", &taskNoRead.ID, "no-read-claim-first")
	completedNoRead := f.completeREST("workerA", *firstNoRead.Run,
		map[string]any{"outcome": "success"}, "no-read-complete-first")
	f.reviewREST("reviewer", taskNoRead.ID, firstNoRead.Run.ID, completedNoRead.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), secretSummary,
		[]map[string]any{
			fdFinding("abababab-abab-4aba-8aba-abababababab", "major",
				"auth.go", 14, secretBody, true),
		}, "no-read-review-first")
	if _, err := f.harness.Pool.Exec(context.Background(),
		`UPDATE tasks SET preferred_until = now() - interval '1 second' WHERE id = $1`,
		taskNoRead.ID); err != nil {
		t.Fatalf("expire preferred_until taskNoRead: %v", err)
	}
	runsBeforeNoReadMCP := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, taskNoRead.ID)
	mcpResult := f.mcpCall("noRead", "task_claim", map[string]any{
		"task_id": string(taskNoRead.ID), "request_key": "no-read-claim-mcp",
	})
	mcpClaimText := fdText(mcpResult)
	if mcpResult.IsError {
		t.Fatalf("MCP noRead claim failed: %s", mcpClaimText)
	}
	var withheldMCP fdClaimResult
	fdDecode(t, []byte(mcpClaimText), &withheldMCP)
	if !withheldMCP.Claimed || withheldMCP.Run == nil {
		t.Fatalf("MCP noRead claim = %s", mcpClaimText)
	}
	if withheldMCP.Continuation != nil {
		t.Fatalf("MCP noRead claim disclosed continuation findings: %s", mcpClaimText)
	}
	leakFree(t, "MCP noRead claim", []byte(mcpClaimText))
	if strings.Contains(mcpClaimText, `"continuation"`) {
		t.Fatalf("MCP noRead claim carries a continuation key: %s", mcpClaimText)
	}
	if runs := f.count(`SELECT count(*) FROM task_runs WHERE task_id = $1`, taskNoRead.ID); runs != runsBeforeNoReadMCP+1 {
		t.Fatalf("MCP noRead claim runs = %d, want %d", runs, runsBeforeNoReadMCP+1)
	}

	// N-FND-02: review requires review scope.
	reviewsBefore := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID)
	_, _, body = f.httpError("noReview", http.MethodPost,
		fmt.Sprintf("/v1/tasks/%s/review", task.ID), map[string]any{
			"run_id":        string(first.Run.ID),
			"task_revision": review.Review.TaskRevision,
			"decision":      string(domain.ReviewDecisionApproved),
			"summary":       "should fail",
			"request_key":   "no-review-rest",
		}, []int{http.StatusForbidden}, string(domain.CodeForbidden))
	leakFree(t, "REST noReview review", body)
	_, mcpText = f.mcpError("noReview", "task_review", map[string]any{
		"task_id":       string(task.ID),
		"run_id":        string(first.Run.ID),
		"task_revision": review.Review.TaskRevision,
		"decision":      string(domain.ReviewDecisionApproved),
		"summary":       "should fail",
		"request_key":   "no-review-mcp",
	}, string(domain.CodeForbidden))
	leakFree(t, "MCP noReview review", []byte(mcpText))
	if reviews := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID); reviews != reviewsBefore {
		t.Fatalf("unauthorized review created a review: %d -> %d", reviewsBefore, reviews)
	}

	// N-FND-07: a review with a stale content revision is rejected and
	// creates no review or findings rows. The lifecycle token is not a
	// content token either (FIND-002).
	staleRevision := completed.Task.ContentRevision + 1
	_, _, body = f.httpError("reviewer", http.MethodPost,
		fmt.Sprintf("/v1/tasks/%s/review", task.ID), map[string]any{
			"run_id":        string(first.Run.ID),
			"task_revision": staleRevision,
			"decision":      string(domain.ReviewDecisionApproved),
			"summary":       "stale",
			"request_key":   "stale-review-rest",
		}, []int{http.StatusConflict}, string(domain.CodeInvalidState))
	leakFree(t, "REST stale review", body)
	if reviews := f.count(`SELECT count(*) FROM task_reviews WHERE task_id = $1`, task.ID); reviews != reviewsBefore {
		t.Fatalf("stale review created a review: %d -> %d", reviewsBefore, reviews)
	}

	// N-FND-11: missing resources return stable errors without findings.
	missingTask := domain.NewTaskID()
	missingRun := domain.NewRunID()
	_, _, body = f.httpError("workerA", http.MethodGet,
		"/v1/tasks/"+string(missingTask), nil, []int{http.StatusNotFound},
		string(domain.CodeNotFound))
	leakFree(t, "REST missing task_get", body)
	_, mcpText = f.mcpError("workerA", "task_get",
		map[string]any{"task_id": string(missingTask)}, string(domain.CodeNotFound))
	leakFree(t, "MCP missing task_get", []byte(mcpText))

	_, _, body = f.httpError("workerA", http.MethodGet,
		fmt.Sprintf("/v1/runs/%s/git-handoff", missingRun), nil,
		[]int{http.StatusNotFound}, string(domain.CodeNotFound))
	leakFree(t, "REST missing handoff", body)
	_, mcpText = f.mcpError("workerA", "run_git_handoff_get",
		map[string]any{"run_id": string(missingRun)}, string(domain.CodeNotFound))
	leakFree(t, "MCP missing handoff", []byte(mcpText))

	_, code := func() (int, string) {
		_, codeStr, data := f.httpError("workerA", http.MethodPost, "/v1/claims", map[string]any{
			"task_id": string(missingTask), "request_key": "missing-claim-rest",
		}, []int{http.StatusConflict}, string(domain.CodeTaskNotClaimable))
		leakFree(t, "REST missing claim", data)
		var failure struct {
			Details map[string]any `json:"details"`
		}
		fdDecode(t, data, &failure)
		if failure.Details["reason"] != "task_not_found" {
			t.Fatalf("missing claim details = %v, want reason task_not_found", failure.Details)
		}
		return 0, codeStr
	}()
	_, mcpText = f.mcpError("workerA", "task_claim", map[string]any{
		"task_id": string(missingTask), "request_key": "missing-claim-mcp",
	}, string(domain.CodeTaskNotClaimable))
	leakFree(t, "MCP missing claim", []byte(mcpText))
	if code != string(domain.CodeTaskNotClaimable) {
		t.Fatalf("missing claim code = %q", code)
	}
}

// TestFindingsDeliveryEventsProjectIsolation covers N-FND-14: an event list
// without filters must not leak another project's findings through the
// global stream (FIND-009, ACC-033).
func TestFindingsDeliveryEventsProjectIsolation(t *testing.T) {
	f := newFindingsFixture(t)
	const secretSummary = "EVENT-SUMMARY-DO-NOT-LEAK"
	const secretBody = "EVENT-BODY-DO-NOT-LEAK"

	task := f.createTask("workerA", map[string]any{
		"title":         "isolated events",
		"review_policy": string(domain.ReviewPolicyRequired),
	})
	first, _ := f.claimREST("workerA", &task.ID, "iso-claim-1")
	completed := f.completeREST("workerA", *first.Run,
		map[string]any{"outcome": "success"}, "iso-complete-1")
	f.reviewREST("reviewer", task.ID, first.Run.ID, completed.Task.ContentRevision,
		"", string(domain.ReviewDecisionChangesRequested), secretSummary,
		[]map[string]any{
			fdFinding("12121212-1212-4121-8121-121212121212", "major",
				"iso.go", 2, secretBody, true),
		}, "iso-review-1")

	checkUnfiltered := func(t *testing.T, label string, status int, data []byte) {
		t.Helper()
		text := string(data)
		if strings.Contains(text, secretSummary) || strings.Contains(text, secretBody) {
			t.Fatalf("%s unfiltered event list leaked findings: %s", label, text)
		}
		if status == http.StatusOK {
			var page fdEventPage
			if err := json.Unmarshal(data, &page); err != nil {
				t.Fatalf("%s decode events: %v", label, err)
			}
			for _, event := range page.Events {
				if event.TaskID != nil && *event.TaskID == task.ID {
					t.Fatalf("%s unfiltered event list returned another project's event: %+v",
						label, event)
				}
			}
			return
		}
		var failure struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal(data, &failure); err != nil {
			t.Fatalf("%s decode error: %v", label, err)
		}
		if failure.Code != string(domain.CodeForbidden) &&
			failure.Code != string(domain.CodeProjectForbidden) {
			t.Fatalf("%s unfiltered event list failed with %q, want forbidden", label, failure.Code)
		}
	}

	status, body := f.doHTTP("foreign", http.MethodGet, "/v1/events", nil)
	checkUnfiltered(t, "REST foreign", status, body)

	result := f.mcpCall("foreign", "event_list", map[string]any{})
	if result.IsError {
		text := fdText(result)
		var failure struct {
			Code string `json:"code"`
		}
		if err := json.Unmarshal([]byte(text), &failure); err != nil {
			t.Fatalf("decode MCP unfiltered error: %v", err)
		}
		if failure.Code != string(domain.CodeForbidden) &&
			failure.Code != string(domain.CodeProjectForbidden) {
			t.Fatalf("MCP unfiltered event list failed with %q, want forbidden", failure.Code)
		}
		checkUnfiltered(t, "MCP foreign", http.StatusForbidden, []byte(text))
	} else {
		checkUnfiltered(t, "MCP foreign", http.StatusOK, []byte(fdText(result)))
	}
}
