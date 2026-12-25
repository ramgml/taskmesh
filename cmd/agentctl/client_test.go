package main

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// writeTemp writes a fixture file and returns its path.
func writeTemp(t *testing.T, dir, name, content string) string {
	t.Helper()
	path := filepath.Join(dir, name)
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

func jsonString(t *testing.T, v any) string {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

// TestCommandsHitDocumentedEndpoints drives every lifecycle command against
// a mock server and asserts method, path, query, headers and body fields.
func TestCommandsHitDocumentedEndpoints(t *testing.T) {
	dir := t.TempDir()
	contextFile := writeTemp(t, dir, "context.json", `{"k":"v"}`)
	dataFile := writeTemp(t, dir, "data.json", `{"pct":50}`)
	resultFile := writeTemp(t, dir, "result.json",
		`{"outcome":"done","checks":[{"name":"go test","status":"passed"}]}`)
	salvagedFile := writeTemp(t, dir, "salvaged.json",
		`{"base_commit":"b1","head_commit":"h1","result_ref":"refs/results/r1","delivery":"remote"}`)
	findingsFile := writeTemp(t, dir, "findings.json",
		`[{"severity":"major","body":"broken","required":true}]`)

	type check struct {
		name   string
		args   []string
		method string
		path   string
		// query assertions: key -> expected values (exact, in order)
		query  map[string][]string
		status int
		header func(t *testing.T, r recordedRequest)
		body   func(t *testing.T, m map[string]any)
	}
	keyHeader := func(want string) func(t *testing.T, r recordedRequest) {
		return func(t *testing.T, r recordedRequest) {
			if got := r.Header.Get("X-Request-Key"); got != want {
				t.Errorf("X-Request-Key = %q, want %q", got, want)
			}
			if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
				t.Errorf("Authorization = %q", got)
			}
		}
	}
	autoKey := func(t *testing.T, r recordedRequest) {
		if got := r.Header.Get("X-Request-Key"); len(got) != 36 {
			t.Errorf("auto X-Request-Key = %q, want a generated 36-char key", got)
		}
		if got := r.Header.Get("Authorization"); got != "Bearer "+testToken {
			t.Errorf("Authorization = %q", got)
		}
	}

	cases := []check{
		{
			name:   "tasks list",
			args:   []string{"tasks", "list", "--status", "ready,failed", "--status", "blocked", "--parent-task-id", "p1", "--only-subtasks", "--limit", "5", "--cursor", "cur1"},
			method: http.MethodGet, path: "/v1/tasks",
			query: map[string][]string{
				"status":         {"ready,failed,blocked"},
				"parent_task_id": {"p1"}, "only_subtasks": {"true"},
				"limit": {"5"}, "cursor": {"cur1"},
			},
			header: func(t *testing.T, r recordedRequest) {
				if got := r.Header.Get("X-Request-Key"); got != "" {
					t.Errorf("GET must not send a request key, got %q", got)
				}
			},
		},
		{
			name:   "tasks get",
			args:   []string{"tasks", "get", "t1", "--reviews-limit", "7"},
			method: http.MethodGet, path: "/v1/tasks/t1",
			query: map[string][]string{"reviews_limit": {"7"}},
		},
		{
			name: "tasks create",
			args: []string{"tasks", "create", "--title", "Fix it", "--instructions", "Do the thing",
				"--acceptance-criterion", "tests pass, really", "--acceptance-criterion", "docs updated",
				"--depends-on", "d1,d2", "--priority", "3",
				"--required-capability", "http", "--execution-policy", "any",
				"--review-policy", "required", "--workspace-mode", "write",
				"--exclusive-resource", "gpu", "--max-attempts", "2", "--lease-seconds", "600",
				"--available-at", "2030-01-01T00:00:00Z", "--context-file", contextFile,
				"--git-profile-id", "gp1", "--base-commit", "abc123",
				"--assignment-policy", "prefer_original", "--preferred-agent-id", "a1",
				"--preferred-until", "2030-01-02T00:00:00Z", "--request-key", "create-key-1"},
			method: http.MethodPost, path: "/v1/tasks",
			header: keyHeader("create-key-1"),
			body: func(t *testing.T, m map[string]any) {
				if m["title"] != "Fix it" || m["request_key"] != "create-key-1" {
					t.Errorf("body = %v", m)
				}
				criteria, _ := m["acceptance_criteria"].([]any)
				if len(criteria) != 2 || criteria[0] != "tests pass, really" {
					t.Errorf("acceptance_criteria = %v (comma inside free text must be kept)", m["acceptance_criteria"])
				}
				if deps := m["depends_on"]; jsonString(t, deps) != `["d1","d2"]` {
					t.Errorf("depends_on = %v", deps)
				}
				ctxObj, _ := m["context"].(map[string]any)
				if ctxObj["k"] != "v" {
					t.Errorf("context = %v", m["context"])
				}
				if m["priority"].(float64) != 3 || m["max_attempts"].(float64) != 2 {
					t.Errorf("priority/max_attempts = %v", m)
				}
				if m["git_profile_id"] != "gp1" || m["preferred_agent_id"] != "a1" {
					t.Errorf("git/preferred ids = %v", m)
				}
			},
		},
		{
			name:   "tasks claim",
			args:   []string{"tasks", "claim", "--task-id", "t9", "--host-id", "h1", "--workspace-id", "w1", "--client-instance-id", "ci1", "--required-capability", "http", "--execution-policy", "any,managed", "--request-key", "claim-key"},
			method: http.MethodPost, path: "/v1/claims",
			header: keyHeader("claim-key"),
			body: func(t *testing.T, m map[string]any) {
				ws, _ := m["workspace"].(map[string]any)
				if ws["host_id"] != "h1" || ws["workspace_id"] != "w1" {
					t.Errorf("workspace = %v", m["workspace"])
				}
				if m["task_id"] != "t9" || m["client_instance_id"] != "ci1" || m["request_key"] != "claim-key" {
					t.Errorf("body = %v", m)
				}
				if got := m["execution_policies"]; jsonString(t, got) != `["any","managed"]` {
					t.Errorf("execution_policies = %v", got)
				}
			},
		},
		{
			name:   "tasks heartbeat",
			args:   []string{"tasks", "heartbeat", "r1", "--fencing-token", "42", "--lease-seconds", "120", "--request-key", "hb-1"},
			method: http.MethodPost, path: "/v1/runs/r1/heartbeat",
			header: keyHeader("hb-1"),
			body: func(t *testing.T, m map[string]any) {
				if m["fencing_token"].(float64) != 42 || m["lease_seconds"].(float64) != 120 {
					t.Errorf("body = %v", m)
				}
				if _, ok := m["request_key"]; ok {
					t.Errorf("heartbeat body must carry the key in the header only: %v", m)
				}
			},
		},
		{
			name:   "tasks progress sends no request key",
			args:   []string{"tasks", "progress", "r1", "--fencing-token", "42", "--client-event-id", "ev-1", "--message", "halfway", "--data-file", dataFile, "--renew-lease", "--lease-seconds", "60"},
			method: http.MethodPost, path: "/v1/runs/r1/events",
			header: func(t *testing.T, r recordedRequest) {
				if got := r.Header.Get("X-Request-Key"); got != "" {
					t.Errorf("progress must not send X-Request-Key, got %q", got)
				}
			},
			body: func(t *testing.T, m map[string]any) {
				if m["client_event_id"] != "ev-1" || m["message"] != "halfway" || m["renew_lease"] != true {
					t.Errorf("body = %v", m)
				}
				data, _ := m["data"].(map[string]any)
				if data["pct"].(float64) != 50 {
					t.Errorf("data = %v", m["data"])
				}
				if _, ok := m["request_key"]; ok {
					t.Errorf("progress body must not carry request_key: %v", m)
				}
			},
		},
		{
			name:   "tasks complete merges result file and summary",
			args:   []string{"tasks", "complete", "r1", "--fencing-token", "42", "--summary", "shipped", "--result-file", resultFile, "--request-key", "comp-1"},
			method: http.MethodPost, path: "/v1/runs/r1/complete",
			header: keyHeader("comp-1"),
			body: func(t *testing.T, m map[string]any) {
				res, _ := m["result"].(map[string]any)
				if res["outcome"] != "done" || res["summary"] != "shipped" {
					t.Errorf("result = %v", res)
				}
				if checks, _ := res["checks"].([]any); len(checks) != 1 {
					t.Errorf("checks = %v", res["checks"])
				}
				if m["request_key"] != "comp-1" {
					t.Errorf("request_key = %v", m["request_key"])
				}
			},
		},
		{
			name:   "tasks complete outcome summary only",
			args:   []string{"tasks", "complete", "r1", "--fencing-token", "42", "--outcome", "ok", "--summary", "fine"},
			method: http.MethodPost, path: "/v1/runs/r1/complete",
			header: autoKey,
			body: func(t *testing.T, m map[string]any) {
				res, _ := m["result"].(map[string]any)
				if res["outcome"] != "ok" || res["summary"] != "fine" {
					t.Errorf("result = %v", res)
				}
			},
		},
		{
			name:   "tasks fail with salvaged",
			args:   []string{"tasks", "fail", "r1", "--fencing-token", "42", "--error-code", "boom", "--message", "it broke", "--retryable", "--salvaged-file", salvagedFile, "--request-key", "fail-1"},
			method: http.MethodPost, path: "/v1/runs/r1/fail",
			header: keyHeader("fail-1"),
			body: func(t *testing.T, m map[string]any) {
				errObj, _ := m["error"].(map[string]any)
				if errObj["code"] != "boom" || errObj["message"] != "it broke" || errObj["retryable"] != true {
					t.Errorf("error = %v", errObj)
				}
				salv, _ := m["salvaged"].(map[string]any)
				if salv["head_commit"] != "h1" {
					t.Errorf("salvaged = %v", salv)
				}
			},
		},
		{
			name:   "tasks block",
			args:   []string{"tasks", "block", "r1", "--fencing-token", "42", "--reason", "need input", "--request-key", "blk-1"},
			method: http.MethodPost, path: "/v1/runs/r1/block",
			header: keyHeader("blk-1"),
			body: func(t *testing.T, m map[string]any) {
				if m["reason"] != "need input" {
					t.Errorf("body = %v", m)
				}
			},
		},
		{
			name:   "tasks release",
			args:   []string{"tasks", "release", "r1", "--fencing-token", "42"},
			method: http.MethodPost, path: "/v1/runs/r1/release",
			header: autoKey,
		},
		{
			name:   "tasks cancel",
			args:   []string{"tasks", "cancel", "t5", "--reason", "obsolete", "--request-key", "can-1"},
			method: http.MethodPost, path: "/v1/tasks/t5/cancel",
			header: keyHeader("can-1"),
			body: func(t *testing.T, m map[string]any) {
				if m["reason"] != "obsolete" {
					t.Errorf("body = %v", m)
				}
			},
		},
		{
			name:   "tasks review",
			args:   []string{"tasks", "review", "t5", "--run-id", "r9", "--task-revision", "3", "--decision", "changes_requested", "--summary", "needs work", "--findings-file", findingsFile, "--resolved-finding-id", "f1,f2", "--request-key", "rev-1"},
			method: http.MethodPost, path: "/v1/tasks/t5/review",
			header: keyHeader("rev-1"),
			body: func(t *testing.T, m map[string]any) {
				if m["run_id"] != "r9" || m["decision"] != "changes_requested" || m["request_key"] != "rev-1" {
					t.Errorf("body = %v", m)
				}
				if m["task_revision"].(float64) != 3 {
					t.Errorf("task_revision = %v", m["task_revision"])
				}
				findings, _ := m["findings"].([]any)
				if len(findings) != 1 {
					t.Errorf("findings = %v", m["findings"])
				}
				if got := m["resolved_finding_ids"]; jsonString(t, got) != `["f1","f2"]` {
					t.Errorf("resolved_finding_ids = %v", got)
				}
			},
		},
		{
			name:   "tasks events",
			args:   []string{"tasks", "events", "--after", "10", "--task-id", "t5", "--run-id", "r9", "--limit", "20"},
			method: http.MethodGet, path: "/v1/events",
			query: map[string][]string{
				"after": {"10"}, "task_id": {"t5"}, "run_id": {"r9"}, "limit": {"20"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMockServer(t, jsonResponder(200, `{"ok":true}`))
			args := append([]string{"--json"}, tc.args...)
			code, stdout, stderr, _ := runCLI(t, args, envFor(mock.url()))
			if code != 0 {
				t.Fatalf("exit=%d stdout=%s stderr=%s", code, stdout, stderr)
			}
			if strings.TrimSpace(stdout) != `{"ok":true}` {
				t.Fatalf("--json must pass the server body through, got %s", stdout)
			}
			reqs := mock.requests()
			if len(reqs) != 1 {
				t.Fatalf("server saw %d requests, want exactly 1", len(reqs))
			}
			r := reqs[0]
			if r.Method != tc.method || r.Path != tc.path {
				t.Fatalf("request = %s %s, want %s %s", r.Method, r.Path, tc.method, tc.path)
			}
			for key, want := range tc.query {
				got := r.Query[key]
				if strings.Join(got, ",") != strings.Join(want, ",") {
					t.Errorf("query %s = %v, want %v", key, got, want)
				}
			}
			if tc.header != nil {
				tc.header(t, r)
			}
			if tc.body != nil {
				tc.body(t, decodeJSONBody(t, r))
			}
			assertTokenAbsent(t, testToken, stdout, stderr)
		})
	}
}

// TestClaimNoContentIsSuccess drives claim against a 204 mock: exit 0 and a
// machine-readable claimed=false in both modes.
func TestClaimNoContentIsSuccess(t *testing.T) {
	mock := newMockServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.WriteHeader(http.StatusNoContent)
	})
	code, stdout, _, _ := runCLI(t, []string{"--json", "tasks", "claim"}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("claim 204 exit=%d stdout=%s, want 0", code, stdout)
	}
	if strings.TrimSpace(stdout) != `{"claimed":false}` {
		t.Fatalf("claim 204 --json stdout = %s", stdout)
	}
	code, stdout, _, _ = runCLI(t, []string{"tasks", "claim"}, envFor(mock.url()))
	if code != 0 || !strings.Contains(stdout, "claimed=false") {
		t.Fatalf("claim 204 human exit=%d stdout=%s", code, stdout)
	}
	reqs := mock.requests()
	if len(reqs) != 2 {
		t.Fatalf("requests=%d", len(reqs))
	}
	k1, k2 := reqs[0].Header.Get("X-Request-Key"), reqs[1].Header.Get("X-Request-Key")
	if k1 == "" || k2 == "" || k1 == k2 {
		t.Fatalf("auto claim keys across invocations: %q %q", k1, k2)
	}
}

// TestClaim200Passthrough checks the claimed=true human summary keeps ids.
func TestClaim200Passthrough(t *testing.T) {
	payload := `{"claimed":true,"task":{"id":"t1"},"run":{"id":"r1","fencing_token":7}}`
	mock := newMockServer(t, jsonResponder(200, payload))
	code, stdout, _, _ := runCLI(t, []string{"tasks", "claim"}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("exit=%d stdout=%s", code, stdout)
	}
	for _, want := range []string{"claimed=true", "task=t1", "run=r1", "fencing_token=7"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("human claim summary %q missing %q", stdout, want)
		}
	}
}

// TestLocalValidationsSendNoRequest covers usage errors that must be caught
// before any HTTP call.
func TestLocalValidationsSendNoRequest(t *testing.T) {
	dir := t.TempDir()
	resultFile := writeTemp(t, dir, "result.json", `{"outcome":"done","summary":"from file"}`)
	mock := newMockServer(t, jsonResponder(200, `{}`))
	env := envFor(mock.url())
	cases := [][]string{
		{"tasks", "claim", "--host-id", "h1"},               // workspace pair incomplete
		{"tasks", "claim", "--workspace-id", "w1"},          // pair incomplete, other side
		{"tasks", "progress", "r1", "--fencing-token", "1"}, // no client-event-id
		{"tasks", "progress", "r1", "--fencing-token", "1", "--client-event-id", "e1", "--request-key", "k"},
		{"tasks", "heartbeat", "r1"}, // no fencing token
		{"tasks", "complete", "r1", "--fencing-token", "1", "--summary", "differs", "--result-file", resultFile},
		{"tasks", "create"}, // no title
		{"tasks", "review", "t1", "--run-id", "r1", "--decision", "maybe"},
		{"tasks", "list", "--limit", "501"},
		{"tasks", "get", "t1", "--reviews-limit", "0"},
		{"tasks", "events", "--limit", "0"},
		{"tasks", "fail", "r1", "--fencing-token", "1", "--error-code", "x"}, // no message
		{"tasks", "get"},                                           // no TASK_ID
		{"tasks", "get", "t1", "extra"},                            // unexpected positional
		{"tasks", "create", "--title", "x", "--context-file", "-"}, // stdin rejected
	}
	for _, args := range cases {
		code, stdout, stderr, _ := runCLI(t, append([]string{"--json"}, args...), env)
		if code != exitUsage {
			t.Errorf("args %v: exit=%d stdout=%s stderr=%s, want 1", args, code, stdout, stderr)
		}
	}
	if n := len(mock.requests()); n != 0 {
		t.Fatalf("local validations sent %d requests, want 0", n)
	}
	// Same-value merge is not a conflict.
	code, _, stderr, _ := runCLI(t, []string{"tasks", "complete", "r1", "--fencing-token", "1",
		"--summary", "from file", "--result-file", resultFile}, env)
	if code != 0 {
		t.Fatalf("same-value merge exit=%d stderr=%s", code, stderr)
	}
	if n := len(mock.requests()); n != 1 {
		t.Fatalf("same-value merge sent %d requests, want 1", n)
	}
}

// TestErrorClassification asserts the exit-code table of proposal §5.
func TestErrorClassification(t *testing.T) {
	cases := []struct {
		name    string
		status  int
		ct      string
		payload string
		code    int
		kind    string
		errCode string
	}{
		{"lease lost 409", 409, "application/json", `{"code":"lease_lost","message":"gone","details":{"run_id":"r1"}}`, exitDomain, "domain", "lease_lost"},
		{"forbidden 403", 403, "application/json", `{"code":"forbidden","message":"no"}`, exitDomain, "domain", "forbidden"},
		{"unauthorized 401 with envelope", 401, "application/json", `{"code":"invalid_request","message":"bad token"}`, exitDomain, "domain", "invalid_request"},
		{"rate limited 429", 429, "application/json", `{"code":"rate_limited","message":"slow down"}`, exitDomain, "domain", "rate_limited"},
		{"not found 404", 404, "application/json", `{"code":"not_found","message":"no task"}`, exitDomain, "domain", "not_found"},
		{"malformed success JSON", 200, "application/json", `not json`, exitProtocol, "protocol", "invalid_json_response"},
		{"wrong content type", 200, "text/plain", `{"ok":true}`, exitProtocol, "protocol", "invalid_json_response"},
		{"plain 500", 500, "text/plain", `boom`, exitServer, "server", "server_error"},
		{"envelope 500", 500, "application/json", `{"code":"internal","message":"db down"}`, exitServer, "server", "internal"},
		{"malformed 400", 400, "text/plain", `bad`, exitProtocol, "protocol", "invalid_json_response"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			mock := newMockServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
				w.Header().Set("Content-Type", tc.ct)
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.payload)
			})
			code, stdout, stderr, _ := runCLI(t, []string{"--json", "tasks", "get", "t1"}, envFor(mock.url()))
			if code != tc.code {
				t.Fatalf("exit=%d, want %d (stdout=%s)", code, tc.code, stdout)
			}
			body := parseErrorEnvelope(t, stdout)
			if body.Kind != tc.kind || body.Code != tc.errCode {
				t.Fatalf("envelope kind/code = %s/%s, want %s/%s", body.Kind, body.Code, tc.kind, tc.errCode)
			}
			if body.HTTPStatus != tc.status {
				t.Errorf("http_status=%d, want %d", body.HTTPStatus, tc.status)
			}
			if tc.errCode == "lease_lost" {
				var details map[string]any
				if err := json.Unmarshal(body.Details, &details); err != nil || details["run_id"] != "r1" {
					t.Errorf("details not preserved: %s", body.Details)
				}
			}
			assertTokenAbsent(t, testToken, stdout, stderr)
		})
	}
	// Human mode: one stderr line with code and message.
	mock := newMockServer(t, jsonResponder(409, `{"code":"lease_lost","message":"gone"}`))
	code, stdout, stderr, _ := runCLI(t, []string{"tasks", "heartbeat", "r1", "--fencing-token", "3"}, envFor(mock.url()))
	if code != exitDomain || stdout != "" || !strings.Contains(stderr, "lease_lost") || !strings.Contains(stderr, "gone") {
		t.Fatalf("human domain error exit=%d stdout=%q stderr=%q", code, stdout, stderr)
	}
	if strings.Count(strings.TrimSpace(stderr), "\n") != 0 {
		t.Fatalf("human error must be one line, got %q", stderr)
	}
}

// TestTransportErrorExposesRequestKey uses a closed server.
func TestTransportErrorExposesRequestKey(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {}))
	srv.Close() // nothing listens any more: connection refused
	env := map[string]string{envURL: srv.URL, envToken: testToken}
	code, stdout, stderr, _ := runCLI(t, []string{"--json", "tasks", "heartbeat", "r1",
		"--fencing-token", "3", "--request-key", "retry-me"}, env)
	if code != exitTransport {
		t.Fatalf("exit=%d stdout=%s, want 3", code, stdout)
	}
	body := parseErrorEnvelope(t, stdout)
	if body.Kind != kindTransport || body.Code != "transport_error" || body.RequestKey != "retry-me" {
		t.Fatalf("envelope = %+v, want transport_error with request_key retry-me", body)
	}
	assertTokenAbsent(t, testToken, stdout, stderr)
}

// TestTimeoutIsTransportError sleeps past --timeout.
func TestTimeoutIsTransportError(t *testing.T) {
	mock := newMockServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		time.Sleep(300 * time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	code, stdout, _, _ := runCLI(t, []string{"--json", "--timeout", "20ms", "tasks", "list"}, envFor(mock.url()))
	if code != exitTransport {
		t.Fatalf("exit=%d stdout=%s, want 3", code, stdout)
	}
	if body := parseErrorEnvelope(t, stdout); body.Kind != kindTransport {
		t.Fatalf("kind=%s, want transport", body.Kind)
	}
}

// TestRedirectRefusal ensures a 302 is a protocol error and the bearer
// token never reaches the redirect target host.
func TestRedirectRefusal(t *testing.T) {
	target := newMockServer(t, jsonResponder(200, `{"secret":true}`))
	source := newMockServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		w.Header().Set("Location", target.url()+"/stolen")
		w.WriteHeader(http.StatusFound)
	})
	code, stdout, _, _ := runCLI(t, []string{"--json", "tasks", "list"}, envFor(source.url()))
	if code != exitProtocol {
		t.Fatalf("exit=%d stdout=%s, want 4", code, stdout)
	}
	if body := parseErrorEnvelope(t, stdout); body.Code != "unexpected_redirect" {
		t.Fatalf("code=%q, want unexpected_redirect", body.Code)
	}
	if n := len(target.requests()); n != 0 {
		t.Fatalf("redirect target received %d requests; Authorization must not follow redirects", n)
	}
}

// TestLostResponseReplay reuses the same explicit key and payload after a
// connection dropped without a response.
func TestLostResponseReplay(t *testing.T) {
	var calls int
	mock := newMockServer(t, func(w http.ResponseWriter, r *http.Request, body []byte) {
		calls++
		if calls == 1 {
			// Drop the connection without answering: a lost response.
			hj, ok := w.(http.Hijacker)
			if !ok {
				t.Error("mock writer is not a hijacker")
				return
			}
			conn, _, err := hj.Hijack()
			if err == nil {
				_ = conn.Close()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"ok":true}`)
	})
	env := envFor(mock.url())
	args := []string{"--json", "tasks", "heartbeat", "r1", "--fencing-token", "5", "--request-key", "lost-1"}
	code, stdout, _, _ := runCLI(t, args, env)
	if code != exitTransport {
		t.Fatalf("lost response exit=%d stdout=%s, want 3", code, stdout)
	}
	if body := parseErrorEnvelope(t, stdout); body.RequestKey != "lost-1" {
		t.Fatalf("transport envelope request_key=%q, want lost-1", body.RequestKey)
	}
	code, stdout, _, _ = runCLI(t, args, env)
	if code != 0 {
		t.Fatalf("replay exit=%d stdout=%s", code, stdout)
	}
	reqs := mock.requests()
	if len(reqs) != 2 {
		t.Fatalf("requests=%d", len(reqs))
	}
	if reqs[0].Header.Get("X-Request-Key") != "lost-1" || reqs[1].Header.Get("X-Request-Key") != "lost-1" {
		t.Fatal("replay did not reuse the same X-Request-Key")
	}
	if string(reqs[0].Body) != string(reqs[1].Body) {
		t.Fatalf("replay payload differs:\n%s\n%s", reqs[0].Body, reqs[1].Body)
	}
}

// TestTaskCommentsListAndCreate covers POST/GET /v1/tasks/{id}/comments:
// query and body fields, the mandatory request key (header and body),
// server-derived author fields never being sent, local validations and a
// domain error keeping exit 5 semantics.
func TestTaskCommentsListAndCreate(t *testing.T) {
	listPayload := `{"comments":[{"id":"cm1","task_id":"t1","author_id":"a1","body":"first","created_at":"2030-01-01T00:00:00Z"}],"next_cursor":"cur-9"}`
	createPayload := `{"comment":{"id":"cm2","task_id":"t1","author_id":"a7","body":"hello","run_id":"r9","created_at":"2030-01-01T00:00:00Z"}}`

	// --- list ---
	mock := newMockServer(t, jsonResponder(200, listPayload))
	code, stdout, stderr, _ := runCLI(t, []string{"--json", "tasks", "comments", "list", "t1", "--cursor", "cur-1", "--limit", "2"}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("comments list exit=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if strings.TrimSpace(stdout) != listPayload {
		t.Fatalf("comments list --json passthrough = %s", stdout)
	}
	reqs := mock.requests()
	if len(reqs) != 1 || reqs[0].Method != http.MethodGet || reqs[0].Path != "/v1/tasks/t1/comments" {
		t.Fatalf("list requests = %+v", reqs)
	}
	if got := reqs[0].Query; got.Get("cursor") != "cur-1" || got.Get("limit") != "2" {
		t.Errorf("list query = %v, want cursor=cur-1 limit=2", got)
	}
	if got := reqs[0].Header.Get("X-Request-Key"); got != "" {
		t.Errorf("list (GET) must not send a request key, got %q", got)
	}
	// Human mode keeps comment id, author and next_cursor.
	code, stdout, _, _ = runCLI(t, []string{"tasks", "comments", "list", "t1"}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("comments list human exit=%d stdout=%s", code, stdout)
	}
	for _, want := range []string{"comment cm1", "author=a1", "next_cursor=cur-9"} {
		if !strings.Contains(stdout, want) {
			t.Errorf("human list summary %q missing %q", stdout, want)
		}
	}

	// --- create with explicit key and all optional links ---
	mock = newMockServer(t, jsonResponder(201, createPayload))
	code, stdout, stderr, _ = runCLI(t, []string{"--json", "tasks", "comments", "create", "t1",
		"--body", "hello", "--run-id", "r9", "--review-id", "rev1", "--finding-id", "f1",
		"--request-key", "comment-key-1"}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("comment create exit=%d stdout=%s stderr=%s", code, stdout, stderr)
	}
	if strings.TrimSpace(stdout) != createPayload {
		t.Fatalf("comment create --json passthrough = %s", stdout)
	}
	reqs = mock.requests()
	if len(reqs) != 1 || reqs[0].Method != http.MethodPost || reqs[0].Path != "/v1/tasks/t1/comments" {
		t.Fatalf("create requests = %+v", reqs)
	}
	if got := reqs[0].Header.Get("X-Request-Key"); got != "comment-key-1" {
		t.Errorf("X-Request-Key = %q, want comment-key-1", got)
	}
	body := decodeJSONBody(t, reqs[0])
	if body["body"] != "hello" || body["run_id"] != "r9" || body["review_id"] != "rev1" || body["finding_id"] != "f1" {
		t.Errorf("create body = %v", body)
	}
	if body["request_key"] != "comment-key-1" {
		t.Errorf("body request_key = %v, want comment-key-1 (matches the header)", body["request_key"])
	}
	for _, forbidden := range []string{"author_id", "id", "created_at"} {
		if _, ok := body[forbidden]; ok {
			t.Errorf("create body must not send server-derived field %q: %v", forbidden, body)
		}
	}
	assertTokenAbsent(t, testToken, stdout, stderr)

	// --- create with auto-generated key, singular alias ---
	mock = newMockServer(t, jsonResponder(201, createPayload))
	code, stdout, _, _ = runCLI(t, []string{"tasks", "comment", "create", "t1", "--body", "hello"}, envFor(mock.url()))
	if code != 0 {
		t.Fatalf("singular alias create exit=%d stdout=%s", code, stdout)
	}
	if !strings.Contains(stdout, "comment cm2") || !strings.Contains(stdout, "author=a7") {
		t.Fatalf("human create summary = %q", stdout)
	}
	reqs = mock.requests()
	if len(reqs) != 1 {
		t.Fatalf("alias requests = %d", len(reqs))
	}
	headerKey := reqs[0].Header.Get("X-Request-Key")
	if len(headerKey) != 36 {
		t.Fatalf("auto X-Request-Key = %q, want a generated 36-char key", headerKey)
	}
	if got := decodeJSONBody(t, reqs[0])["request_key"]; got != headerKey {
		t.Errorf("body request_key = %v, want same generated key as header %q", got, headerKey)
	}
	if _, ok := decodeJSONBody(t, reqs[0])["run_id"]; ok {
		t.Error("run_id must be omitted when --run-id is not given")
	}

	// --- local validations send no request ---
	mock = newMockServer(t, jsonResponder(200, `{}`))
	env := envFor(mock.url())
	invalid := [][]string{
		{"tasks", "comments", "create", "t1"},                                      // no --body
		{"tasks", "comments", "create", "t1", "--body", "  "},                      // whitespace-only body
		{"tasks", "comments", "create", "t1", "--body", "x", "--finding-id", "f1"}, // finding without review
		{"tasks", "comments", "list", "t1", "--limit", "0"},
		{"tasks", "comments", "list", "t1", "--limit", "101"},
		{"tasks", "comments"},                 // no subcommand
		{"tasks", "comments", "delete", "t1"}, // unknown subcommand
		{"tasks", "comments", "list"},         // no TASK_ID
	}
	for _, args := range invalid {
		if code, out, errOut, _ := runCLI(t, append([]string{"--json"}, args...), env); code != exitUsage {
			t.Errorf("args %v: exit=%d stdout=%s stderr=%s, want 1", args, code, out, errOut)
		}
	}
	if n := len(mock.requests()); n != 0 {
		t.Fatalf("local validations sent %d requests, want 0", n)
	}

	// --- domain error keeps exit 5 and the server code ---
	mock = newMockServer(t, jsonResponder(403, `{"code":"forbidden","message":"tasks:comment scope required"}`))
	code, stdout, _, _ = runCLI(t, []string{"--json", "tasks", "comments", "create", "t1", "--body", "hi"}, envFor(mock.url()))
	if code != exitDomain {
		t.Fatalf("forbidden create exit=%d stdout=%s, want 5", code, stdout)
	}
	if envBody := parseErrorEnvelope(t, stdout); envBody.Kind != kindDomain || envBody.Code != "forbidden" || envBody.HTTPStatus != 403 {
		t.Fatalf("envelope = %+v", envBody)
	}
}
