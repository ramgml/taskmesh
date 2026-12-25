package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// recordedRequest captures one HTTP request received by a mock server.
type recordedRequest struct {
	Method      string
	Path        string
	Query       url.Values
	Header      http.Header
	Body        []byte
	ContentType string
}

// mockServer records every request and delegates the response to respond.
type mockServer struct {
	server *httptest.Server
	mu     sync.Mutex
	reqs   []recordedRequest
}

func newMockServer(t *testing.T, respond func(w http.ResponseWriter, r *http.Request, body []byte)) *mockServer {
	t.Helper()
	m := &mockServer{}
	m.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		m.mu.Lock()
		m.reqs = append(m.reqs, recordedRequest{
			Method: r.Method, Path: r.URL.Path, Query: r.URL.Query(),
			Header: r.Header.Clone(), Body: body, ContentType: r.Header.Get("Content-Type"),
		})
		m.mu.Unlock()
		respond(w, r, body)
	}))
	t.Cleanup(m.server.Close)
	return m
}

func (m *mockServer) requests() []recordedRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]recordedRequest, len(m.reqs))
	copy(out, m.reqs)
	return out
}

func (m *mockServer) url() string { return m.server.URL }

// jsonResponder replies with a fixed status, content type and payload.
func jsonResponder(status int, payload string) func(http.ResponseWriter, *http.Request, []byte) {
	return func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(status)
		_, _ = io.WriteString(w, payload)
	}
}

const testToken = "test-token-xyz"

// envFor builds a getenv map pointing at the mock server.
func envFor(serverURL string) map[string]string {
	return map[string]string{
		envURL:   serverURL,
		envToken: testToken,
	}
}

// runCLI executes one invocation against the given environment.
func runCLI(t *testing.T, args []string, env map[string]string) (code int, stdout, stderr string, a *app) {
	t.Helper()
	return runCLIWithTTY(t, args, env, false)
}

func runCLIWithTTY(t *testing.T, args []string, env map[string]string, tty bool) (int, string, string, *app) {
	t.Helper()
	var outBuf, errBuf bytes.Buffer
	a := &app{
		stdout:      &outBuf,
		stderr:      &errBuf,
		getenv:      func(k string) string { return env[k] },
		stdoutIsTTY: tty,
	}
	code := a.execute(args)
	return code, outBuf.String(), errBuf.String(), a
}

// decodeJSONBody decodes a recorded JSON request body.
func decodeJSONBody(t *testing.T, req recordedRequest) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal(req.Body, &m); err != nil {
		t.Fatalf("request body is not a JSON object: %v (%s)", err, req.Body)
	}
	return m
}

// parseErrorEnvelope decodes a --json error output.
func parseErrorEnvelope(t *testing.T, stdout string) errorEnvelopeBody {
	t.Helper()
	var env errorEnvelope
	dec := json.NewDecoder(strings.NewReader(stdout))
	if err := dec.Decode(&env); err != nil {
		t.Fatalf("stdout is not one JSON error envelope: %v\n%s", err, stdout)
	}
	// Exactly one JSON value on stdout.
	var extra any
	if err := dec.Decode(&extra); err == nil {
		t.Fatalf("stdout holds more than one JSON value: %s", stdout)
	}
	if env.Error.Code == "" {
		t.Fatalf("error envelope without code: %s", stdout)
	}
	return env.Error
}

func assertTokenAbsent(t *testing.T, token, stdout, stderr string) {
	t.Helper()
	if strings.Contains(stdout, token) || strings.Contains(stderr, token) {
		t.Fatalf("token leaked into output\nstdout: %s\nstderr: %s", stdout, stderr)
	}
}

// --- request key generation ------------------------------------------------

func TestGenerateRequestKeyUniqueAndShaped(t *testing.T) {
	seen := map[string]bool{}
	for i := 0; i < 200; i++ {
		key, err := generateRequestKey()
		if err != nil {
			t.Fatal(err)
		}
		if len(key) != 36 || key[8] != '-' || key[13] != '-' || key[18] != '-' || key[23] != '-' {
			t.Fatalf("key %q is not UUID-shaped", key)
		}
		if key[14] != '4' {
			t.Fatalf("key %q is not version 4", key)
		}
		if seen[key] {
			t.Fatalf("duplicate generated key %q", key)
		}
		seen[key] = true
	}
}

func TestResolveRequestKeyReuseWithinInvocation(t *testing.T) {
	env := map[string]string{}
	newApp := func() *app {
		return &app{getenv: func(k string) string { return env[k] }}
	}
	fv, cerr := parseCommandFlags(nil, map[string]flagKind{"request-key": kindString})
	if cerr != nil {
		t.Fatal(cerr)
	}
	a := newApp()
	k1, cerr := a.resolveRequestKey(fv)
	if cerr != nil || k1 == "" {
		t.Fatalf("first resolve = %q, %v", k1, cerr)
	}
	k2, cerr := a.resolveRequestKey(fv)
	if cerr != nil || k2 != k1 {
		t.Fatalf("second resolve in one invocation = %q, want same %q", k2, k1)
	}
	k3, _ := newApp().resolveRequestKey(fv)
	if k3 == k1 {
		t.Fatal("a new invocation produced the same automatic key")
	}
	// Explicit key wins and is validated.
	fvExplicit, _ := parseCommandFlags([]string{"--request-key", "my-key"}, map[string]flagKind{"request-key": kindString})
	k4, cerr := newApp().resolveRequestKey(fvExplicit)
	if cerr != nil || k4 != "my-key" {
		t.Fatalf("explicit key = %q, %v", k4, cerr)
	}
	fvLong, _ := parseCommandFlags([]string{"--request-key", strings.Repeat("k", 201)},
		map[string]flagKind{"request-key": kindString})
	if _, cerr := newApp().resolveRequestKey(fvLong); cerr == nil || cerr.Exit != exitUsage {
		t.Fatalf("overlong key error = %v, want usage", cerr)
	}
}

// --- URL normalization -----------------------------------------------------

func TestNormalizeBaseURL(t *testing.T) {
	cases := []struct {
		raw  string
		want string
	}{
		{"https://host.example", "https://host.example/v1"},
		{"https://host.example/", "https://host.example/v1"},
		{"https://host.example/v1", "https://host.example/v1"},
		{"https://host.example/v1/", "https://host.example/v1"},
		{"http://127.0.0.1:8080", "http://127.0.0.1:8080/v1"},
		{"https://host.example/prefix", "https://host.example/prefix/v1"},
	}
	for _, tc := range cases {
		got, cerr := normalizeBaseURL(tc.raw)
		if cerr != nil {
			t.Fatalf("normalize(%q): %v", tc.raw, cerr)
		}
		if got != tc.want {
			t.Errorf("normalize(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
	for _, raw := range []string{
		"", "https://host.example/mcp", "https://host.example/v1/mcp",
		"ftp://host.example", "https://host.example?x=1", "https://user:pass@host.example",
	} {
		if _, cerr := normalizeBaseURL(raw); cerr == nil || cerr.Exit != exitConfig {
			t.Errorf("normalize(%q) error = %v, want config exit 2", raw, cerr)
		}
	}
}

// --- global flag parsing ---------------------------------------------------

func TestJSONFlagWorksAtEveryPosition(t *testing.T) {
	mock := newMockServer(t, jsonResponder(200, `{"id":"t1","title":"Task","status":"ready"}`))
	env := envFor(mock.url())
	variants := [][]string{
		{"--json", "tasks", "get", "t1"},
		{"tasks", "--json", "get", "t1"},
		{"tasks", "get", "--json", "t1"},
		{"tasks", "get", "t1", "--json"},
		{"--json=true", "tasks", "get", "t1"},
	}
	for _, args := range variants {
		code, stdout, stderr, _ := runCLI(t, args, env)
		if code != 0 {
			t.Fatalf("args %v: exit=%d stderr=%s", args, code, stderr)
		}
		var got map[string]any
		if err := json.Unmarshal([]byte(strings.TrimSpace(stdout)), &got); err != nil {
			t.Fatalf("args %v: stdout not JSON: %q", args, stdout)
		}
		if got["id"] != "t1" {
			t.Fatalf("args %v: stdout = %s", args, stdout)
		}
	}
	reqs := mock.requests()
	if len(reqs) != len(variants) {
		t.Fatalf("server saw %d requests, want %d", len(reqs), len(variants))
	}
	for _, r := range reqs {
		if r.Method != http.MethodGet || r.Path != "/v1/tasks/t1" {
			t.Errorf("unexpected request %s %s", r.Method, r.Path)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
			t.Errorf("Authorization = %q", got)
		}
		if strings.Contains(r.Path, "/mcp") {
			t.Error("request went to an MCP path")
		}
	}
}

func TestTokenFlagIsForbidden(t *testing.T) {
	mock := newMockServer(t, jsonResponder(200, `{}`))
	env := envFor(mock.url())
	code, stdout, stderr, _ := runCLI(t, []string{"--json", "tasks", "list", "--token", "s3cr3t-value"}, env)
	if code != exitUsage {
		t.Fatalf("exit=%d, want %d (stdout=%s stderr=%s)", code, exitUsage, stdout, stderr)
	}
	envBody := parseErrorEnvelope(t, stdout)
	if envBody.Kind != kindUsage || envBody.Code != "invalid_flag" {
		t.Fatalf("envelope = %+v", envBody)
	}
	assertTokenAbsent(t, "s3cr3t-value", stdout, stderr)
	if len(mock.requests()) != 0 {
		t.Fatal("a request was sent despite the forbidden --token flag")
	}
	// Also the --token=value form before the namespace.
	code, _, _, _ = runCLI(t, []string{"--token=abc", "tasks", "list"}, env)
	if code != exitUsage {
		t.Fatalf("--token=value exit=%d, want %d", code, exitUsage)
	}
}

func TestTokenSourcesAndConflict(t *testing.T) {
	mock := newMockServer(t, jsonResponder(200, `{"tasks":[]}`))
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")
	if err := os.WriteFile(tokenFile, []byte("  file-token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Token from --token-file, trimmed.
	env := map[string]string{envURL: mock.url()}
	code, _, stderr, _ := runCLI(t, []string{"tasks", "list", "--token-file", tokenFile}, env)
	if code != 0 {
		t.Fatalf("token-file run exit=%d stderr=%s", code, stderr)
	}
	if got := mock.requests()[0].Header.Get("Authorization"); got != "Bearer file-token" {
		t.Fatalf("Authorization = %q, want Bearer file-token", got)
	}
	// Token from env TASKMESH_AGENTCTL_TOKEN_FILE.
	env2 := map[string]string{envURL: mock.url(), envTokenFile: tokenFile}
	code, _, stderr, _ = runCLI(t, []string{"tasks", "list"}, env2)
	if code != 0 {
		t.Fatalf("env token-file run exit=%d stderr=%s", code, stderr)
	}
	// Both sources at once: config error exit 2, no request.
	before := len(mock.requests())
	env3 := map[string]string{envURL: mock.url(), envToken: "env-token"}
	code, stdout, stderr, _ := runCLI(t, []string{"--json", "tasks", "list", "--token-file", tokenFile}, env3)
	if code != exitConfig {
		t.Fatalf("conflict exit=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if body := parseErrorEnvelope(t, stdout); body.Code != "token_source_conflict" {
		t.Fatalf("conflict code = %q", body.Code)
	}
	assertTokenAbsent(t, "env-token", stdout, stderr)
	assertTokenAbsent(t, "file-token", stdout, stderr)
	if len(mock.requests()) != before {
		t.Fatal("a request was sent with conflicting token sources")
	}
}

func TestMissingURLNeverFallsBackToMCPEnv(t *testing.T) {
	env := map[string]string{
		"TASKMESH_MCP_URL": "https://mcp.example", // must be ignored
		envToken:           testToken,
	}
	code, stdout, _, _ := runCLI(t, []string{"--json", "tasks", "list"}, env)
	if code != exitConfig {
		t.Fatalf("exit=%d stdout=%s, want 2", code, stdout)
	}
	if body := parseErrorEnvelope(t, stdout); body.Code != "missing_url" {
		t.Fatalf("code=%q, want missing_url", body.Code)
	}
}

func TestMissingTokenIsConfigError(t *testing.T) {
	env := map[string]string{envURL: "https://host.example"}
	code, stdout, _, _ := runCLI(t, []string{"--json", "tasks", "list"}, env)
	if code != exitConfig {
		t.Fatalf("exit=%d stdout=%s, want 2", code, stdout)
	}
	if body := parseErrorEnvelope(t, stdout); body.Code != "missing_token" {
		t.Fatalf("code=%q, want missing_token", body.Code)
	}
}

func TestURLFlagOverridesEnv(t *testing.T) {
	mock := newMockServer(t, jsonResponder(200, `{"tasks":[]}`))
	env := map[string]string{envURL: "http://127.0.0.1:1", envToken: testToken}
	code, _, stderr, _ := runCLI(t, []string{"tasks", "list", "--url", mock.url()}, env)
	if code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, stderr)
	}
}

func TestVersionHelpAndUsageErrors(t *testing.T) {
	code, stdout, _, _ := runCLI(t, []string{"--version"}, map[string]string{})
	if code != 0 || !strings.Contains(stdout, "agentctl") {
		t.Fatalf("--version exit=%d stdout=%q", code, stdout)
	}
	code, stdout, _, _ = runCLI(t, []string{"--help"}, map[string]string{})
	if code != 0 || !strings.Contains(stdout, "tasks claim") {
		t.Fatalf("--help exit=%d stdout=%q", code, stdout)
	}
	code, stdout, _, _ = runCLI(t, []string{"--json"}, map[string]string{})
	if code != exitUsage {
		t.Fatalf("no command exit=%d, want 1", code)
	}
	_ = parseErrorEnvelope(t, stdout)
	code, _, stderr, _ := runCLI(t, []string{"bogus"}, map[string]string{})
	if code != exitUsage || !strings.Contains(stderr, "invalid_flag") {
		t.Fatalf("unknown namespace exit=%d stderr=%s", code, stderr)
	}
	code, _, _, _ = runCLI(t, []string{"tasks", "bogus"}, map[string]string{})
	if code != exitUsage {
		t.Fatalf("unknown tasks command exit=%d, want 1", code)
	}
	code, _, _, _ = runCLI(t, []string{"tasks", "list", "--retries", "3"}, map[string]string{})
	if code != exitUsage {
		t.Fatalf("--retries (not in MVP) exit=%d, want 1", code)
	}
	code, _, _, _ = runCLI(t, []string{"tasks", "list", "--timeout", "banana"}, map[string]string{})
	if code != exitUsage {
		t.Fatalf("bad timeout exit=%d, want 1", code)
	}
	code, _, _, _ = runCLI(t, []string{"tasks", "list", "--nope"}, map[string]string{})
	if code != exitUsage {
		t.Fatalf("unknown flag exit=%d, want 1", code)
	}
}

// --- JSON file loading -----------------------------------------------------

func TestJSONFileShapesAndStdinRejection(t *testing.T) {
	dir := t.TempDir()
	obj := filepath.Join(dir, "obj.json")
	arr := filepath.Join(dir, "arr.json")
	bad := filepath.Join(dir, "bad.json")
	for path, content := range map[string]string{
		obj: `{"a":1}`, arr: `[1,2]`, bad: `{nope`,
	} {
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	if _, cerr := loadJSONFile(obj, "--x", "object"); cerr != nil {
		t.Fatalf("object file: %v", cerr)
	}
	if _, cerr := loadJSONFile(arr, "--x", "object"); cerr == nil || cerr.Exit != exitUsage {
		t.Fatalf("array as object error = %v, want usage", cerr)
	}
	if _, cerr := loadJSONFile(bad, "--x", "object"); cerr == nil || cerr.Exit != exitUsage {
		t.Fatalf("malformed error = %v, want usage", cerr)
	}
	if _, cerr := loadJSONFile("-", "--x", "object"); cerr == nil || cerr.Exit != exitUsage {
		t.Fatalf("stdin error = %v, want usage", cerr)
	}
	if _, cerr := loadJSONFile(filepath.Join(dir, "missing.json"), "--x", "object"); cerr == nil || cerr.Exit != exitFileIO {
		t.Fatalf("missing file error = %v, want file_io", cerr)
	}
	if _, cerr := loadJSONFile(dir, "--x", "object"); cerr == nil || cerr.Exit != exitFileIO {
		t.Fatalf("directory error = %v, want file_io", cerr)
	}
}
