package runner

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestReportSurvivesTheDeadlineOfTheWork checks that the report of the
// outcome of a task reaches the server even when the work ran out of time.
//
// The report has its own deadline, and the deadline starts when the report
// begins. A report that counts from the start of the work dies before it
// begins: the server never learns that the run is over, and the task returns
// to the queue forever (SPEC §14 LEASE-009).
func TestReportSurvivesTheDeadlineOfTheWork(t *testing.T) {
	var mutex sync.Mutex
	reported := []string{}

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/fail"):
			mutex.Lock()
			reported = append(reported, "fail")
			mutex.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"failed"}`))
		case strings.Contains(r.URL.Path, "/artifacts"):
			w.WriteHeader(http.StatusCreated)
			_, _ = w.Write([]byte(`{"id":"artifact"}`))
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"running"}`))
		}
	}))
	defer server.Close()

	root := t.TempDir()
	executor := filepath.Join(root, "executor.sh")
	script := "#!/usr/bin/env bash\nsleep 30\n"
	if err := os.WriteFile(executor, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultConfig()
	cfg.ServerURL = server.URL
	cfg.Token = "tm_test"
	cfg.WorkspaceRoot = filepath.Join(root, "workspaces")
	cfg.Executor = executor
	cfg.Isolation = "none"
	// The deadline of the report is shorter than the work: the report has
	// to start its own countdown when the work is over.
	cfg.Timeout = Duration{3 * time.Second}
	cfg.ReportTimeout = Duration{time.Second}
	cfg.HeartbeatInterval = Duration{time.Minute}
	cfg.LeaseSeconds = 300
	cfg.PollInterval = Duration{time.Second}

	agent := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))
	claim := claimResult{
		Claimed: true,
		Task:    taskPayload{ID: "task-1", Title: "the task"},
		Run:     runPayload{ID: "run-1", FencingToken: 1},
	}

	err := agent.execute(context.Background(), claim)
	if err == nil {
		t.Fatal("the failed task is reported as a failure")
	}

	mutex.Lock()
	defer mutex.Unlock()
	if len(reported) == 0 {
		t.Fatal("the server did not receive the report of the failed task")
	}
}

// TestReportContextStartsWhenTheReportBegins checks that the deadline of the
// report is counted from the moment of the report.
func TestReportContextStartsWhenTheReportBegins(t *testing.T) {
	cfg := DefaultConfig()
	cfg.ReportTimeout = Duration{2 * time.Second}
	agent := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))

	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	reportCtx, cancelReport := agent.reportContext(ctx)
	defer cancelReport()

	// The context of the work is over, the context of the report is alive.
	if reportCtx.Err() != nil {
		t.Fatalf("the context of the report is dead: %v", reportCtx.Err())
	}
	select {
	case <-reportCtx.Done():
		t.Fatal("the context of the report died with the work")
	case <-time.After(200 * time.Millisecond):
	}

	// The report ends with its own deadline.
	time.Sleep(2100 * time.Millisecond)
	if reportCtx.Err() == nil {
		t.Fatal("the context of the report outlived its own deadline")
	}
}

// TestExecutorOutputIsJSON checks that the executor of a task prints a JSON
// document: the runner reads the outcome of the work from it.
func TestExecutorOutputIsJSON(t *testing.T) {
	root := t.TempDir()
	executor := filepath.Join(root, "executor.sh")
	script := "#!/usr/bin/env bash\necho '{\"outcome\":\"success\",\"summary\":\"готово\"}'\n"
	if err := os.WriteFile(executor, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	cfg := DefaultConfig()
	cfg.Executor = executor
	cfg.WorkspaceRoot = filepath.Join(root, "workspaces")
	cfg.Isolation = "none"
	agent := New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil)))

	output, err := agent.runExecutor(context.Background(), root, claimResult{
		Task: taskPayload{ID: "task-1"},
		Run:  runPayload{ID: "run-1"},
	})
	if err != nil {
		t.Fatalf("the executor failed: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal([]byte(`{"outcome":"`+output.Outcome+`"}`), &decoded); err != nil {
		t.Fatalf("the outcome of the executor is not readable: %v", err)
	}
	if output.Outcome != "success" {
		t.Fatalf("the outcome of the executor is %q", output.Outcome)
	}
}
