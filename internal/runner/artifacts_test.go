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

	"github.com/taskmesh/taskmesh/internal/artifacts"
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

// TestArtifactRequestKeyIsStableAndDistinct checks the idempotency key of an
// upload: a retry of the same logical upload rebuilds the same key, while
// every other upload of the run gets its own key.
func TestArtifactRequestKeyIsStableAndDistinct(t *testing.T) {
	content := []byte("the report\n")
	base := artifactRequestKey("run-1", "report.md", "text/markdown", sha256Hex(content))

	if again := artifactRequestKey("run-1", "report.md", "text/markdown", sha256Hex(content)); again != base {
		t.Fatalf("the retry of the same upload has to reuse the key: %q != %q", again, base)
	}
	if !strings.HasPrefix(base, "runner-artifact:") {
		t.Fatalf("the key is not a runner artifact key: %q", base)
	}
	if len(base) > artifacts.MaxRequestKeyBytes {
		t.Fatalf("the key exceeds the limit of %d bytes: %d", artifacts.MaxRequestKeyBytes, len(base))
	}
	if strings.ContainsAny(base, " \t\r\n") {
		t.Fatalf("the key must not hold whitespace: %q", base)
	}

	for name, key := range map[string]string{
		"another run":        artifactRequestKey("run-2", "report.md", "text/markdown", sha256Hex(content)),
		"another name":       artifactRequestKey("run-1", "agent.log", "text/markdown", sha256Hex(content)),
		"another media type": artifactRequestKey("run-1", "report.md", "text/plain", sha256Hex(content)),
		"another content":    artifactRequestKey("run-1", "report.md", "text/markdown", sha256Hex([]byte("other\n"))),
	} {
		if key == base {
			t.Fatalf("the key of %s must differ: %q", name, key)
		}
		if len(key) != len(base) {
			t.Fatalf("the length of the key of %s = %d, want %d: the key is a digest and not a listing of its inputs",
				name, len(key), len(base))
		}
		if len(key) > artifacts.MaxRequestKeyBytes {
			t.Fatalf("the key of %s exceeds the limit of %d bytes: %d",
				name, artifacts.MaxRequestKeyBytes, len(key))
		}
	}

	// A long artifact name does not push the key over the limit: the key is
	// a digest and not a listing of its inputs.
	long := strings.Repeat("n", artifacts.MaxRequestKeyBytes)
	key := artifactRequestKey("run-1", long, "text/plain", sha256Hex([]byte("x")))
	if len(key) > artifacts.MaxRequestKeyBytes {
		t.Fatalf("the key with a long name exceeds the limit of %d bytes: %d",
			artifacts.MaxRequestKeyBytes, len(key))
	}
	if len(key) != len(base) {
		t.Fatalf("the length of the key with a long name = %d, want %d", len(key), len(base))
	}
}

// TestUploadArtifactSendsTheRequestKey checks that the upload carries the
// request key the REST profile requires, and that a retry of the same upload
// sends the same key: the server replays the stored artifact instead of
// creating a second one.
func TestUploadArtifactSendsTheRequestKey(t *testing.T) {
	var mutex sync.Mutex
	var keys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mutex.Lock()
		keys = append(keys, r.Header.Get("X-Request-Key"))
		mutex.Unlock()
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"artifact-1","name":"report.md","size":3}`))
	}))
	defer server.Close()

	client := &client{baseURL: server.URL, token: "test-token", http: server.Client()}
	content := []byte("the report\n")
	uploads := []struct {
		name string
		key  string
	}{
		{name: "report.md", key: artifactRequestKey("run-1", "report.md", "text/plain", sha256Hex(content))},
		// The retry after a lost answer repeats the same logical upload.
		{name: "report.md", key: artifactRequestKey("run-1", "report.md", "text/plain", sha256Hex(content))},
		{name: "agent.log", key: artifactRequestKey("run-1", "agent.log", "text/plain", sha256Hex(content))},
	}
	for _, upload := range uploads {
		if _, err := client.uploadArtifact(t.Context(), "run-1", upload.name, "text/plain", content, 7); err != nil {
			t.Fatalf("the upload of %s failed: %v", upload.name, err)
		}
	}

	mutex.Lock()
	defer mutex.Unlock()
	if len(keys) != len(uploads) {
		t.Fatalf("the server has to receive %d uploads: %d", len(uploads), len(keys))
	}
	for i, upload := range uploads {
		if keys[i] == "" {
			t.Fatalf("the upload of %s has no request key", upload.name)
		}
		if keys[i] != upload.key {
			t.Fatalf("the upload of %s sent the key %q, want %q", upload.name, keys[i], upload.key)
		}
		if len(keys[i]) > artifacts.MaxRequestKeyBytes {
			t.Fatalf("the request key of the upload of %s exceeds the limit of %d bytes: %d",
				upload.name, artifacts.MaxRequestKeyBytes, len(keys[i]))
		}
	}
	if keys[0] != keys[1] {
		t.Fatalf("the retry of the same upload has to send the same key: %q != %q", keys[1], keys[0])
	}
	if keys[0] == keys[2] {
		t.Fatalf("another upload of the run has to send its own key: %q", keys[2])
	}
}
