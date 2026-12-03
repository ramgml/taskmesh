package runner

import (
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
)

// uploaded is an artifact that the runner sent to the server.
type uploaded struct {
	name string
	size int
}

// TestUploadReportsStoresTheFilesThatAreNotInTheCommit checks that the
// report and the log of the agent are stored as artifacts.
//
// The code of the task travels through the git host: the files that are not
// a part of the commit describe the run, so they are stored as artifacts.
func TestUploadReportsStoresTheFilesThatAreNotInTheCommit(t *testing.T) {
	var mutex sync.Mutex
	var names []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := r.ParseMultipartForm(32 << 20); err != nil {
			t.Errorf("parse the upload: %v", err)
			return
		}
		file, header, err := r.FormFile("file")
		if err != nil {
			t.Errorf("read the file of the upload: %v", err)
			return
		}
		defer file.Close()
		content, err := io.ReadAll(file)
		if err != nil {
			t.Errorf("read the content of the upload: %v", err)
			return
		}
		mutex.Lock()
		names = append(names, header.Filename)
		mutex.Unlock()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"id":   "artifact-" + header.Filename,
			"name": header.Filename,
			"size": len(content),
		})
	}))
	defer server.Close()

	workspace := t.TempDir()
	if err := os.WriteFile(filepath.Join(workspace, "report.md"),
		[]byte("the report\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "agent.log"),
		[]byte("the diagnostics\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	agent := &Agent{
		client: &client{baseURL: server.URL, http: server.Client()},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	agent.uploadReports(t.Context(), claimResult{
		Task: taskPayload{ID: "task-1"},
		Run:  runPayload{ID: "run-1", FencingToken: 7},
	}, workspace)

	mutex.Lock()
	defer mutex.Unlock()
	if len(names) != 2 {
		t.Fatalf("the report and the log have to be uploaded: %v", names)
	}
	joined := strings.Join(names, ",")
	if !strings.Contains(joined, "report.md") || !strings.Contains(joined, "agent.log") {
		t.Fatalf("the report and the log have to be uploaded: %v", names)
	}
}
