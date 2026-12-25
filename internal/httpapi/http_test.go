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
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/httpapi"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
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
	server    *httptest.Server
	token     string
	principal *auth.Principal
	harness   *testkit.Harness
	storage   string
	limits    httpapi.Limits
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

	f := &fixture{
		harness: h,
		storage: t.TempDir(),
		limits: httpapi.Limits{
			MaxRequestBytes:    1 << 20,
			RateLimitPerMinute: rate,
			RateBurst:          burst,
		},
	}
	f.start(t)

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
			domain.ScopeTasksComment,
		},
		TokenHash: hash,
	}); err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	f.token = raw
	f.principal = &auth.Principal{
		AgentID:   agent.ID,
		ProjectID: project.ID,
		Scopes:    agent.Scopes,
	}
	return f
}

// start builds the API server on the harness database and the storage
// directory of the fixture.
//
// A second call replaces the server: the database and the volume survive, the
// state of the process does not. It is the restart the replay of a request key
// has to survive (SPEC §19 IDEM-002).
func (f *fixture) start(t *testing.T) {
	t.Helper()

	storage, err := artifacts.NewLocalStorage(f.storage)
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	handler := httpapi.New(httpapi.Dependencies{
		Tasks:     tasks.NewService(f.harness.Pool),
		Claims:    claim.NewService(f.harness.Pool),
		Runs:      runs.NewService(f.harness.Pool, runs.DefaultLimits()),
		Commands:  commands.NewService(f.harness.Pool),
		Comments:  comments.NewService(f.harness.Pool),
		Artifacts: artifacts.NewService(f.harness.Pool, storage),
		Auth:      &auth.Authenticator{Store: pgauth.NewStore(f.harness.Pool)},
		Health:    app.NewHealthHandler(f.harness.Pool, 0, "test"),
		Limits:    f.limits,
		RateLimiter: ratelimit.New(f.limits.RateLimitPerMinute,
			f.limits.RateBurst),
	})

	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	if f.server != nil {
		f.server.Close()
	}
	f.server = server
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
	run := f.startRun(t, "upload an artifact")
	content := []byte("the content of the artifact")
	checksum := fmt.Sprintf("%x", sha256.Sum256(content))

	status, raw := f.uploadArtifact(t, string(run.ID),
		artifactFields(run, content, "result.txt"), content, "upload-artifact-1")
	if status != http.StatusCreated {
		t.Fatalf("upload status = %d: %s", status, raw)
	}

	var artifact domain.Artifact
	decode(t, raw, &artifact)
	if artifact.Size != int64(len(content)) {
		t.Fatalf("size = %d, want %d", artifact.Size, len(content))
	}
	if artifact.SHA256 != checksum {
		t.Fatalf("checksum = %q, want %q", artifact.SHA256, checksum)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want %q", artifact.State, domain.ArtifactStateFinalized)
	}

	status, data := f.do(t, http.MethodGet, "/v1/artifacts/"+string(artifact.ID)+"/content", nil)
	if status != http.StatusOK {
		t.Fatalf("download status = %d: %s", status, data)
	}
	if !bytes.Equal(data, content) {
		t.Fatalf("the content = %q, want %q", data, content)
	}
}

// The artifact upload is a one-shot operation, so its request key is
// mandatory (SPEC §25 ART-001): a request without the header is a validation
// failure, not a second artifact.
func TestArtifactUploadRequiresTheRequestKey(t *testing.T) {
	f := newFixture(t)
	run := f.startRun(t, "require the request key")
	content := []byte("the content of the artifact")

	status, raw := f.uploadArtifact(t, string(run.ID),
		artifactFields(run, content, "result.txt"), content, "")
	if status != http.StatusBadRequest {
		t.Fatalf("upload status = %d, want 400: %s", status, raw)
	}

	var failure struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	decode(t, raw, &failure)
	if failure.Code != string(domain.CodeInvalidRequest) {
		t.Fatalf("code = %q, want %q", failure.Code, domain.CodeInvalidRequest)
	}
	if !strings.Contains(failure.Message, "X-Request-Key") {
		t.Fatalf("message = %q, want the missing header named", failure.Message)
	}
	if count := f.artifactCount(t, run.ID); count != 0 {
		t.Fatalf("artifacts = %d, want 0", count)
	}
}

// The request key is bounded by artifacts.MaxRequestKeyBytes bytes, the same
// limit the service enforces: a key at the limit is accepted, one byte more is
// rejected before the body is read, and the check counts bytes, not runes.
func TestArtifactUploadRequestKeyLengthIsEnforced(t *testing.T) {
	f := newFixture(t)
	content := []byte("the content of the artifact")

	tooLong := f.startRun(t, "too long request key")
	status, raw := f.uploadArtifact(t, string(tooLong.ID),
		artifactFields(tooLong, content, "result.txt"), content,
		strings.Repeat("k", artifacts.MaxRequestKeyBytes+1))
	if status != http.StatusBadRequest {
		t.Fatalf("upload status = %d, want 400: %s", status, raw)
	}
	var failure struct {
		Code    string `json:"code"`
		Message string `json:"message"`
	}
	decode(t, raw, &failure)
	if failure.Code != string(domain.CodeInvalidRequest) {
		t.Fatalf("code = %q, want %q", failure.Code, domain.CodeInvalidRequest)
	}
	if want := fmt.Sprintf("must not exceed %d bytes", artifacts.MaxRequestKeyBytes); !strings.Contains(failure.Message, want) {
		t.Fatalf("message = %q, want %q", failure.Message, want)
	}
	if count := f.artifactCount(t, tooLong.ID); count != 0 {
		t.Fatalf("artifacts = %d, want 0", count)
	}

	// A multi-byte key below the limit in runes but above it in bytes is
	// still rejected: the bound is measured in bytes.
	multibyte := f.startRun(t, "multi-byte request key")
	status, raw = f.uploadArtifact(t, string(multibyte.ID),
		artifactFields(multibyte, content, "result.txt"), content,
		strings.Repeat("ж", artifacts.MaxRequestKeyBytes/2+1))
	if status != http.StatusBadRequest {
		t.Fatalf("upload status = %d, want 400: %s", status, raw)
	}
	decode(t, raw, &failure)
	if failure.Code != string(domain.CodeInvalidRequest) {
		t.Fatalf("code = %q, want %q", failure.Code, domain.CodeInvalidRequest)
	}
	if count := f.artifactCount(t, multibyte.ID); count != 0 {
		t.Fatalf("artifacts = %d, want 0", count)
	}

	atLimit := f.startRun(t, "request key at the limit")
	status, raw = f.uploadArtifact(t, string(atLimit.ID),
		artifactFields(atLimit, content, "result.txt"), content,
		strings.Repeat("k", artifacts.MaxRequestKeyBytes))
	if status != http.StatusCreated {
		t.Fatalf("upload status = %d, want 201: %s", status, raw)
	}
	if count := f.artifactCount(t, atLimit.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
}

// A retry with the same key and payload returns the finalized artifact of the
// first upload and does not create a second one (SPEC §19 IDEM-001/002).
func TestArtifactUploadReplaysTheFinalizedArtifact(t *testing.T) {
	f := newFixture(t)
	run := f.startRun(t, "replay the upload")
	content := []byte("the content of the artifact")
	fields := artifactFields(run, content, "result.txt")

	status, raw := f.uploadArtifact(t, string(run.ID), fields, content, "artifact-replay-1")
	if status != http.StatusCreated {
		t.Fatalf("first upload status = %d: %s", status, raw)
	}
	var first domain.Artifact
	decode(t, raw, &first)

	status, raw = f.uploadArtifact(t, string(run.ID), fields, content, "artifact-replay-1")
	if status != http.StatusCreated {
		t.Fatalf("replayed upload status = %d, want 201: %s", status, raw)
	}
	var replayed domain.Artifact
	decode(t, raw, &replayed)
	if replayed.ID != first.ID {
		t.Fatalf("replayed artifact = %q, want %q", replayed.ID, first.ID)
	}
	if replayed.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want %q", replayed.State, domain.ArtifactStateFinalized)
	}
	if count := f.artifactCount(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
}

// The same key with another payload is a conflict, not a replay (SPEC §19
// IDEM-001).
func TestArtifactUploadWithOtherPayloadConflicts(t *testing.T) {
	f := newFixture(t)
	run := f.startRun(t, "conflict on the payload")
	content := []byte("the content of the artifact")

	status, raw := f.uploadArtifact(t, string(run.ID),
		artifactFields(run, content, "result.txt"), content, "artifact-conflict-1")
	if status != http.StatusCreated {
		t.Fatalf("first upload status = %d: %s", status, raw)
	}

	other := []byte("another content")
	status, raw = f.uploadArtifact(t, string(run.ID),
		artifactFields(run, other, "other.txt"), other, "artifact-conflict-1")
	assertConflict(t, status, raw)

	if count := f.artifactCount(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
}

// The same key on another Run is a conflict: the fingerprint includes the
// target resource (SPEC §19 IDEM-001).
func TestArtifactUploadWithSameKeyOnAnotherRunConflicts(t *testing.T) {
	f := newFixture(t)
	first := f.startRun(t, "conflict on the run")
	second := f.startRun(t, "another run")
	content := []byte("the content of the artifact")

	status, raw := f.uploadArtifact(t, string(first.ID),
		artifactFields(first, content, "result.txt"), content, "artifact-conflict-2")
	if status != http.StatusCreated {
		t.Fatalf("first upload status = %d: %s", status, raw)
	}

	status, raw = f.uploadArtifact(t, string(second.ID),
		artifactFields(second, content, "result.txt"), content, "artifact-conflict-2")
	assertConflict(t, status, raw)

	if count := f.artifactCount(t, second.ID); count != 0 {
		t.Fatalf("artifacts of the second run = %d, want 0", count)
	}
}

// Concurrent uploads with one key create one artifact and every retry gets
// the same response once its record is ready (SPEC §19 IDEM-003).
func TestConcurrentArtifactUploadsWithOneKeyCreateOneArtifact(t *testing.T) {
	f := newFixture(t)
	run := f.startRun(t, "concurrent uploads")
	content := []byte("the content of the artifact")
	fields := artifactFields(run, content, "result.txt")

	const requests = 8
	type result struct {
		status int
		body   []byte
		err    error
	}
	results := make([]result, requests)
	var group sync.WaitGroup
	for i := 0; i < requests; i++ {
		group.Add(1)
		go func(index int) {
			defer group.Done()
			status, body, err := f.upload(string(run.ID), fields, content, "artifact-concurrent-1")
			results[index] = result{status: status, body: body, err: err}
		}(i)
	}
	group.Wait()

	created := make(map[domain.ArtifactID]bool, requests)
	for _, item := range results {
		if item.err != nil {
			t.Fatalf("upload failed: %v", item.err)
		}
		if item.status != http.StatusCreated {
			t.Fatalf("upload status = %d, want 201: %s", item.status, item.body)
		}
		var artifact domain.Artifact
		decode(t, item.body, &artifact)
		created[artifact.ID] = true
	}
	if len(created) != 1 {
		t.Fatalf("created artifacts = %d, want 1: %v", len(created), created)
	}
	if count := f.artifactCount(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
}

// A replay works after the API restarts on the same database and the same
// artifact volume (SPEC §19 IDEM-002).
func TestArtifactUploadReplaySurvivesARestart(t *testing.T) {
	f := newFixture(t)
	run := f.startRun(t, "replay after a restart")
	content := []byte("the content of the artifact")
	fields := artifactFields(run, content, "result.txt")

	status, raw := f.uploadArtifact(t, string(run.ID), fields, content, "artifact-restart-1")
	if status != http.StatusCreated {
		t.Fatalf("first upload status = %d: %s", status, raw)
	}
	var first domain.Artifact
	decode(t, raw, &first)

	f.start(t)

	status, raw = f.uploadArtifact(t, string(run.ID), fields, content, "artifact-restart-1")
	if status != http.StatusCreated {
		t.Fatalf("replayed upload status = %d, want 201: %s", status, raw)
	}
	var replayed domain.Artifact
	decode(t, raw, &replayed)
	if replayed.ID != first.ID {
		t.Fatalf("replayed artifact = %q, want %q", replayed.ID, first.ID)
	}
	if count := f.artifactCount(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}

	status, data := f.do(t, http.MethodGet, "/v1/artifacts/"+string(first.ID)+"/content", nil)
	if status != http.StatusOK {
		t.Fatalf("download status = %d: %s", status, data)
	}
	if !bytes.Equal(data, content) {
		t.Fatalf("the content = %q, want %q", data, content)
	}
}

// A replay with the key of the original upload survives a takeover of the run
// (SPEC §19 IDEM-002): the key, not the current owner of the run, authorizes
// the already finalized artifact.
func TestArtifactUploadReplaySurvivesATakeover(t *testing.T) {
	f := newFixture(t)
	run := f.startRun(t, "replay after a takeover")
	content := []byte("the content of the artifact")
	fields := artifactFields(run, content, "result.txt")

	status, raw := f.uploadArtifact(t, string(run.ID), fields, content,
		"artifact-takeover-1")
	if status != http.StatusCreated {
		t.Fatalf("first upload status = %d: %s", status, raw)
	}
	var first domain.Artifact
	decode(t, raw, &first)

	// A takeover hands the run to another agent of the project. The uploader
	// is the agent behind f.token, so the run of a taken over task must not
	// point at the agent that created it.
	taker, err := pgauth.NewStore(f.harness.Pool).CreateAgent(context.Background(),
		domain.Agent{
			ProjectID: f.principal.ProjectID,
			Name:      "taker",
			Scopes:    []domain.Scope{domain.ScopeTasksRead, domain.ScopeTasksExecute},
			TokenHash: "taker-token-hash",
		})
	if err != nil {
		t.Fatalf("create the takeover agent: %v", err)
	}
	if _, err := f.harness.Pool.Exec(context.Background(),
		`UPDATE task_runs SET status = 'expired', agent_id = $2, finished_at = now()
		 WHERE id = $1`, run.ID, taker.ID); err != nil {
		t.Fatalf("take the run over: %v", err)
	}
	var owner domain.AgentID
	if err := f.harness.QueryRow(
		`SELECT agent_id FROM task_runs WHERE id = $1`, run.ID).Scan(&owner); err != nil {
		t.Fatalf("read the run owner: %v", err)
	}
	if owner != taker.ID {
		t.Fatalf("run owner = %q, want the takeover agent %q", owner, taker.ID)
	}
	if owner == run.AgentID {
		t.Fatalf("run owner = %q, want an agent other than the uploader", owner)
	}

	status, raw = f.uploadArtifact(t, string(run.ID), fields, content,
		"artifact-takeover-1")
	if status != http.StatusCreated {
		t.Fatalf("replayed upload status = %d, want 201: %s", status, raw)
	}
	var replayed domain.Artifact
	decode(t, raw, &replayed)
	if replayed.ID != first.ID {
		t.Fatalf("replayed artifact = %q, want %q", replayed.ID, first.ID)
	}
	if count := f.artifactCount(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
}

// startRun creates a task and claims it, so the fixture identity owns an
// active Run.
func (f *fixture) startRun(t *testing.T, title string) domain.Run {
	t.Helper()

	status, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{
		"title": title, "instructions": "write it",
	})
	if status != http.StatusCreated {
		t.Fatalf("create status = %d: %s", status, data)
	}

	status, data = f.do(t, http.MethodPost, "/v1/claims", map[string]any{
		"request_key": "claim-" + title,
	})
	if status != http.StatusOK {
		t.Fatalf("claim status = %d: %s", status, data)
	}
	var claimed struct {
		Run domain.Run `json:"run"`
	}
	decode(t, data, &claimed)
	return claimed.Run
}

// artifactFields returns the multipart metadata of an artifact upload.
func artifactFields(run domain.Run, content []byte, name string) map[string]string {
	return map[string]string{
		"name":          name,
		"media_type":    "text/plain",
		"sha256":        fmt.Sprintf("%x", sha256.Sum256(content)),
		"fencing_token": strconv.FormatInt(int64(run.FencingToken), 10),
	}
}

// uploadArtifact sends a multipart artifact upload and fails the test on a
// transport error. An empty key means that X-Request-Key is not sent.
func (f *fixture) uploadArtifact(t *testing.T, runID string,
	fields map[string]string, content []byte, key string) (int, []byte) {
	t.Helper()

	status, body, err := f.upload(runID, fields, content, key)
	if err != nil {
		t.Fatalf("upload: %v", err)
	}
	return status, body
}

// upload sends the multipart request without failing the test, so that it can
// be used from a goroutine.
func (f *fixture) upload(runID string, fields map[string]string,
	content []byte, key string) (int, []byte, error) {

	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	part, err := writer.CreateFormFile("file", "result.txt")
	if err != nil {
		return 0, nil, err
	}
	if _, err := part.Write(content); err != nil {
		return 0, nil, err
	}
	for field, value := range fields {
		if err := writer.WriteField(field, value); err != nil {
			return 0, nil, err
		}
	}
	if err := writer.Close(); err != nil {
		return 0, nil, err
	}

	request, err := http.NewRequest(http.MethodPost,
		f.server.URL+"/v1/runs/"+runID+"/artifacts", &body)
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Authorization", "Bearer "+f.token)
	request.Header.Set("Content-Type", writer.FormDataContentType())
	if key != "" {
		request.Header.Set("X-Request-Key", key)
	}

	response, err := http.DefaultClient.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = response.Body.Close() }()

	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return 0, nil, err
	}
	return response.StatusCode, raw, nil
}

// artifactCount returns the number of stored artifacts of a Run.
func (f *fixture) artifactCount(t *testing.T, runID domain.RunID) int {
	t.Helper()

	var count int
	if err := f.harness.QueryRow(
		"SELECT count(*) FROM artifacts WHERE run_id = $1", runID).Scan(&count); err != nil {
		t.Fatalf("count artifacts: %v", err)
	}
	return count
}

// assertConflict checks the idempotency conflict response.
func assertConflict(t *testing.T, status int, body []byte) {
	t.Helper()

	if status != http.StatusConflict {
		t.Fatalf("status = %d, want 409: %s", status, body)
	}
	var failure struct {
		Code string `json:"code"`
	}
	decode(t, body, &failure)
	if failure.Code != string(domain.CodeIdempotencyConflict) {
		t.Fatalf("code = %q, want %q", failure.Code, domain.CodeIdempotencyConflict)
	}
}

// TestFailureCarriesTheSalvagedWorkOverREST checks the failed-run read model:
// a plain failure stores no salvage, and a valid block is stored apart from
// the result (SPEC §26 GIT-011).
func TestFailureCarriesTheSalvagedWorkOverREST(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	profileID := domain.NewGitProfileID()
	if _, err := f.harness.Pool.Exec(ctx,
		`INSERT INTO project_git_profiles (id, project_id, name, source_remote,
		    result_remote, target_branch, result_ref_prefix, allowed_hosts)
		 VALUES ($1, $2, $3, 'git@example.com:src.git',
		    'git@example.com:res.git', 'main', 'refs/heads/taskmesh/', ARRAY['example.com'])`,
		profileID, f.principal.ProjectID, profileID.String()); err != nil {
		t.Fatalf("insert profile: %v", err)
	}
	base := strings.Repeat("a", 40)

	createTask := func(title string) domain.Task {
		status, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{
			"title": title, "git_profile_id": string(profileID), "base_commit": base,
		})
		if status != http.StatusCreated {
			t.Fatalf("create status = %d: %s", status, data)
		}
		var task domain.Task
		decode(t, data, &task)
		return task
	}
	claim := func(task domain.Task) (domain.Run, *domain.GitHandoff) {
		status, data := f.do(t, http.MethodPost, "/v1/claims", map[string]any{
			"task_id": string(task.ID), "request_key": "claim-" + string(task.ID),
		})
		if status != http.StatusOK {
			t.Fatalf("claim status = %d: %s", status, data)
		}
		var result struct {
			Run     domain.Run         `json:"run"`
			Handoff *domain.GitHandoff `json:"handoff"`
		}
		decode(t, data, &result)
		if result.Handoff == nil {
			t.Fatalf("the run has no Git handoff: %s", data)
		}
		return result.Run, result.Handoff
	}
	fail := func(run domain.Run, salvaged map[string]any) {
		body := map[string]any{
			"fencing_token": run.FencingToken,
			"error": map[string]any{
				"code": "temporary", "message": "boom", "retryable": true,
			},
		}
		if salvaged != nil {
			body["salvaged"] = salvaged
		}
		status, data := f.do(t, http.MethodPost,
			fmt.Sprintf("/v1/runs/%s/fail", run.ID), body)
		if status != http.StatusOK {
			t.Fatalf("fail status = %d: %s", status, data)
		}
	}
	runs := func(task domain.Task) []domain.Run {
		status, data := f.do(t, http.MethodGet, "/v1/tasks/"+string(task.ID), nil)
		if status != http.StatusOK {
			t.Fatalf("get status = %d: %s", status, data)
		}
		var detail struct {
			Runs []domain.Run `json:"runs"`
		}
		decode(t, data, &detail)
		return detail.Runs
	}

	plainTask := createTask("plain failure")
	plainRun, _ := claim(plainTask)
	fail(plainRun, nil)
	plainRuns := runs(plainTask)
	if len(plainRuns) != 1 || plainRuns[0].Salvaged != nil {
		t.Fatalf("a plain failure carries a salvage: %+v", plainRuns)
	}

	gitTask := createTask("salvaged failure")
	gitRun, handoff := claim(gitTask)
	fail(gitRun, map[string]any{
		"base_commit": handoff.BaseCommit,
		"head_commit": strings.Repeat("b", 40),
		"result_ref":  handoff.ResultRef,
		"delivery":    "remote",
	})
	gitRuns := runs(gitTask)
	if len(gitRuns) != 1 {
		t.Fatalf("runs = %d, want 1", len(gitRuns))
	}
	if gitRuns[0].Salvaged == nil || gitRuns[0].Salvaged.ResultRef != handoff.ResultRef {
		t.Fatalf("salvage = %+v", gitRuns[0].Salvaged)
	}
	if gitRuns[0].Result != nil {
		t.Fatalf("the salvage is stored as the result: %+v", gitRuns[0].Result)
	}
}

// A REST review resolves a subset of the previous changes_requested
// findings and task_get returns the ids on the new review in its JSON
// (SPEC FIND-014).
func TestReviewResolvesPreviousFindingsOverREST(t *testing.T) {
	f := newFixture(t)

	status, data := f.do(t, http.MethodPost, "/v1/tasks", map[string]any{
		"title": "resolved over REST", "review_policy": string(domain.ReviewPolicyRequired),
	})
	if status != http.StatusCreated {
		t.Fatalf("create status = %d: %s", status, data)
	}
	var task domain.Task
	decode(t, data, &task)

	claimAndComplete := func(key string) domain.Run {
		status, data := f.do(t, http.MethodPost, "/v1/claims", map[string]any{
			"task_id": string(task.ID), "request_key": key,
		})
		if status != http.StatusOK {
			t.Fatalf("claim status = %d: %s", status, data)
		}
		var claimed struct {
			Run domain.Run `json:"run"`
		}
		decode(t, data, &claimed)
		status, data = f.do(t, http.MethodPost,
			fmt.Sprintf("/v1/runs/%s/complete", claimed.Run.ID), map[string]any{
				"fencing_token": claimed.Run.FencingToken,
				"result":        map[string]any{"outcome": "success"},
			})
		if status != http.StatusOK {
			t.Fatalf("complete status = %d: %s", status, data)
		}
		return claimed.Run
	}

	findingIDs := []string{
		"11111111-1111-4111-8111-111111111111",
		"22222222-2222-4222-8222-222222222222",
	}
	first := claimAndComplete("claim-1")
	status, data = f.do(t, http.MethodPost,
		fmt.Sprintf("/v1/tasks/%s/review", task.ID), map[string]any{
			"run_id": string(first.ID), "decision": string(domain.ReviewDecisionChangesRequested),
			"summary": "fix", "request_key": "review-1",
			"findings": []any{
				map[string]any{"id": findingIDs[0], "severity": "major", "body": "one", "required": true},
				map[string]any{"id": findingIDs[1], "severity": "major", "body": "two", "required": true},
			},
		})
	if status != http.StatusOK {
		t.Fatalf("first review status = %d: %s", status, data)
	}

	second := claimAndComplete("claim-2")
	status, data = f.do(t, http.MethodPost,
		fmt.Sprintf("/v1/tasks/%s/review", task.ID), map[string]any{
			"run_id": string(second.ID), "decision": string(domain.ReviewDecisionApproved),
			"summary": "fixed", "request_key": "review-2",
			"resolved_finding_ids": []any{findingIDs[0]},
		})
	if status != http.StatusOK {
		t.Fatalf("second review status = %d: %s", status, data)
	}
	var reviewed struct {
		Review domain.Review `json:"review"`
	}
	decode(t, data, &reviewed)
	if len(reviewed.Review.ResolvedFindingIDs) != 1 ||
		reviewed.Review.ResolvedFindingIDs[0] != domain.ReviewFindingID(findingIDs[0]) {
		t.Fatalf("resolved = %v", reviewed.Review.ResolvedFindingIDs)
	}

	status, data = f.do(t, http.MethodGet, "/v1/tasks/"+string(task.ID), nil)
	if status != http.StatusOK {
		t.Fatalf("get status = %d: %s", status, data)
	}
	if !strings.Contains(string(data), `"resolved_finding_ids":["`+findingIDs[0]+`"]`) {
		t.Fatalf("task_get JSON misses resolved ids: %s", data)
	}
	if !strings.Contains(string(data), `"resolved_finding_ids":[]`) {
		t.Fatalf("task_get JSON misses empty resolved ids of the first review: %s", data)
	}
}
