//go:build integration

package httpapi_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/httpapi"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

type fixture struct {
	server    *httptest.Server
	token     string
	principal *auth.Principal
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	return newFixtureWithLimits(t, 600, 60)
}

// newFixtureWithLimits creates a fixture with a custom request rate.
func newFixtureWithLimits(t *testing.T, rate, burst int) *fixture {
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
	agent, err := store.CreateAgent(ctx, domain.Agent{
		ProjectID: project.ID,
		Name:      "worker",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead, domain.ScopeTasksCreate,
			domain.ScopeTasksExecute, domain.ScopeReview, domain.ScopeAdministration,
		},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
		TokenHash:    "hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	storage, err := artifacts.NewLocalStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	authenticator := &auth.Authenticator{Store: store}
	handler := httpapi.New(httpapi.Dependencies{
		Tasks:     tasks.NewService(h.Pool),
		Claims:    claim.NewService(h.Pool),
		Runs:      runs.NewService(h.Pool, runs.DefaultLimits()),
		Commands:  commands.NewService(h.Pool),
		Artifacts: artifacts.NewService(h.Pool, storage),
		Auth:      authenticator,
		Health:    app.NewHealthHandler(h.Pool, 0, "test"),
		Limits: httpapi.Limits{
			MaxRequestBytes:    1 << 20,
			RateLimitPerMinute: rate,
			RateBurst:          burst,
		},
		RateLimiter: ratelimit.New(rate, burst),
	})

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)

	raw, hash, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	if _, err := store.CreateAgent(ctx, domain.Agent{
		ProjectID: project.ID,
		Name:      "http",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead, domain.ScopeTasksCreate,
			domain.ScopeTasksExecute, domain.ScopeReview, domain.ScopeAdministration,
		},
		TokenHash: hash,
	}); err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	return &fixture{
		server: server,
		token:  raw,
		principal: &auth.Principal{
			AgentID:   agent.ID,
			ProjectID: project.ID,
			Scopes:    agent.Scopes,
		},
	}
}

// do sends a request to the API.
func (f *fixture) do(t *testing.T, method, path string, body any) (int, []byte) {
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
	request.Header.Set("Authorization", "Bearer "+f.token)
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

// decode reads a JSON response.
func decode(t *testing.T, data []byte, target any) {
	t.Helper()
	if err := json.Unmarshal(data, target); err != nil {
		t.Fatalf("decode response %s: %v", data, err)
	}
}

func TestHealthEndpointsAreOpen(t *testing.T) {
	f := newFixture(t)

	response, err := http.Get(f.server.URL + "/healthz")
	if err != nil {
		t.Fatalf("get healthz: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("status = %d", response.StatusCode)
	}
}

func TestRequestWithoutTokenIsRejected(t *testing.T) {
	f := newFixture(t)

	response, err := http.Get(f.server.URL + "/v1/tasks")
	if err != nil {
		t.Fatalf("get tasks: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusUnauthorized &&
		response.StatusCode != http.StatusForbidden {
		t.Fatalf("status = %d, want 401 or 403", response.StatusCode)
	}
}

func TestTaskLifecycleOverREST(t *testing.T) {
	f := newFixture(t)

	status, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{
		"title": "implement the parser", "instructions": "write it",
	})
	if status != http.StatusCreated {
		t.Fatalf("create status = %d: %s", status, data)
	}
	var created domain.Task
	decode(t, data, &created)
	if created.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q", created.Status)
	}

	status, data = f.do(t, http.MethodPost, "/v1/claims", map[string]any{
		"request_key": "claim-1",
	})
	if status != http.StatusOK {
		t.Fatalf("claim status = %d: %s", status, data)
	}
	var claimResult struct {
		Claimed bool        `json:"claimed"`
		Run     domain.Run  `json:"run"`
		Task    domain.Task `json:"task"`
	}
	decode(t, data, &claimResult)
	if !claimResult.Claimed {
		t.Fatal("the task must be claimed")
	}
	if claimResult.Task.Status != domain.TaskStatusRunning {
		t.Fatalf("task status = %q", claimResult.Task.Status)
	}

	status, data = f.do(t, http.MethodPost,
		fmt.Sprintf("/v1/runs/%s/heartbeat", claimResult.Run.ID),
		map[string]any{"fencing_token": claimResult.Run.FencingToken})
	if status != http.StatusOK {
		t.Fatalf("heartbeat status = %d: %s", status, data)
	}

	status, data = f.do(t, http.MethodPost,
		fmt.Sprintf("/v1/runs/%s/events", claimResult.Run.ID),
		map[string]any{
			"fencing_token":   claimResult.Run.FencingToken,
			"client_event_id": "progress-1",
			"message":         "half way",
		})
	if status != http.StatusCreated {
		t.Fatalf("progress status = %d: %s", status, data)
	}

	status, data = f.do(t, http.MethodPost,
		fmt.Sprintf("/v1/runs/%s/complete", claimResult.Run.ID),
		map[string]any{
			"fencing_token": claimResult.Run.FencingToken,
			"result":        map[string]any{"outcome": "success", "summary": "done"},
		})
	if status != http.StatusOK {
		t.Fatalf("complete status = %d: %s", status, data)
	}

	status, data = f.do(t, http.MethodGet, "/v1/tasks/"+string(created.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("get status = %d: %s", status, data)
	}
	var detail struct {
		Task domain.Task `json:"task"`
	}
	decode(t, data, &detail)
	if detail.Task.Status != domain.TaskStatusDone {
		t.Fatalf("status = %q, want done", detail.Task.Status)
	}
}

func TestClaimWithoutTaskReturnsNoContent(t *testing.T) {
	f := newFixture(t)

	status, data := f.do(t, http.MethodPost, "/v1/claims", map[string]any{})
	if status != http.StatusNoContent {
		t.Fatalf("status = %d, want 204: %s", status, data)
	}
}

func TestUnknownFieldIsRejected(t *testing.T) {
	f := newFixture(t)

	status, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{
		"title": "task", "unknown_field": true,
	})
	if status != http.StatusBadRequest {
		t.Fatalf("status = %d, want 400: %s", status, data)
	}
	var failure struct {
		Code string `json:"code"`
	}
	decode(t, data, &failure)
	if failure.Code != string(domain.CodeInvalidRequest) {
		t.Fatalf("code = %q", failure.Code)
	}
}

func TestPatchOfARunningTaskIsRejected(t *testing.T) {
	f := newFixture(t)

	_, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{"title": "task"})
	var created domain.Task
	decode(t, data, &created)

	_, data = f.do(t, http.MethodPost, "/v1/claims", map[string]any{})
	var claimResult struct {
		Run domain.Run `json:"run"`
	}
	decode(t, data, &claimResult)

	status, data := f.do(t, http.MethodPatch, "/v1/tasks/"+string(created.ID), map[string]any{
		"expected_revision": created.Revision,
		"title":             "changed",
	})
	if status != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", status, data)
	}
	var failure struct {
		Code string `json:"code"`
	}
	decode(t, data, &failure)
	if failure.Code != string(domain.CodeInvalidState) {
		t.Fatalf("code = %q, want invalid_state", failure.Code)
	}
}

func TestEventsAreReturnedInCursorOrder(t *testing.T) {
	f := newFixture(t)

	_, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{"title": "task"})
	var created domain.Task
	decode(t, data, &created)

	status, data := f.do(t, http.MethodGet, "/v1/events?task_id="+string(created.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("status = %d: %s", status, data)
	}
	var page struct {
		Events []struct {
			Cursor int64  `json:"cursor"`
			Type   string `json:"type"`
		} `json:"events"`
	}
	decode(t, data, &page)
	if len(page.Events) == 0 {
		t.Fatal("the events must be listed")
	}
	for i := 1; i < len(page.Events); i++ {
		if page.Events[i].Cursor <= page.Events[i-1].Cursor {
			t.Fatal("the cursors must increase")
		}
	}
}

func TestRateLimitRejectsExcessRequests(t *testing.T) {
	limited := newFixtureWithLimits(t, 1, 1)

	status, data := limited.do(t, http.MethodPost, "/v1/tasks",
		map[string]any{"title": "task"})
	if status != http.StatusCreated {
		t.Fatalf("the first request must pass: %d %s", status, data)
	}

	status, data = limited.do(t, http.MethodPost, "/v1/tasks",
		map[string]any{"title": "task"})
	if status != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429: %s", status, data)
	}
	var failure struct {
		Code string `json:"code"`
	}
	decode(t, data, &failure)
	if failure.Code != string(domain.CodeRateLimited) {
		t.Fatalf("code = %q, want rate_limited", failure.Code)
	}
}

func TestOversizedRequestIsRejected(t *testing.T) {
	f := newFixture(t)

	large := strings.Repeat("a", 2*1024*1024)
	status, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{
		"title": "task", "instructions": large,
	})
	if status != http.StatusBadRequest && status != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want 400 or 413: %s", status, data)
	}
}

// The multipart profile of an artifact keeps the content of the file: the
// part of a multipart body cannot be read after the reader moved on.
func TestArtifactUploadKeepsTheContent(t *testing.T) {
	f := newFixture(t)

	status, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{
		"title": "upload an artifact", "instructions": "write it",
	})
	if status != http.StatusCreated {
		t.Fatalf("create status = %d: %s", status, data)
	}

	status, data = f.do(t, http.MethodPost, "/v1/claims", map[string]any{
		"request_key": "claim-artifact",
	})
	if status != http.StatusOK {
		t.Fatalf("claim status = %d: %s", status, data)
	}
	var claimResult struct {
		Run domain.Run `json:"run"`
	}
	decode(t, data, &claimResult)

	content := []byte("the content of the artifact")
	checksum := fmt.Sprintf("%x", sha256.Sum256(content))

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", "result.txt")
	if err != nil {
		t.Fatalf("create the form file: %v", err)
	}
	if _, err := part.Write(content); err != nil {
		t.Fatalf("write the content: %v", err)
	}
	for field, value := range map[string]string{
		"name":          "result.txt",
		"media_type":    "text/plain",
		"sha256":        checksum,
		"fencing_token": fmt.Sprintf("%d", claimResult.Run.FencingToken),
	} {
		if err := writer.WriteField(field, value); err != nil {
			t.Fatalf("write the field: %v", err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close the writer: %v", err)
	}

	request, err := http.NewRequest(http.MethodPost,
		f.server.URL+"/v1/runs/"+string(claimResult.Run.ID)+"/artifacts", &body)
	if err != nil {
		t.Fatalf("build request: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+f.token)
	request.Header.Set("Content-Type", writer.FormDataContentType())

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		t.Fatalf("send request: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	raw, _ := io.ReadAll(response.Body)
	if response.StatusCode != http.StatusCreated {
		t.Fatalf("upload status = %d: %s", response.StatusCode, raw)
	}

	var artifact domain.Artifact
	decode(t, raw, &artifact)
	if artifact.Size != int64(len(content)) {
		t.Fatalf("size = %d, want %d", artifact.Size, len(content))
	}
	if artifact.SHA256 != checksum {
		t.Fatalf("checksum = %q, want %q", artifact.SHA256, checksum)
	}

	status, data = f.do(t, http.MethodGet, "/v1/artifacts/"+string(artifact.ID)+"/content", nil)
	if status != http.StatusOK {
		t.Fatalf("download status = %d: %s", status, data)
	}
	if !bytes.Equal(data, content) {
		t.Fatalf("the content = %q, want %q", data, content)
	}
}
