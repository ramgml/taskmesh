package runner

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestDeliverBundleStoresTheCodeOfTheResult checks that the result of the
// task is delivered as a bundle when the git host does not take the commit.
//
// The bundle holds the history of the workspace, so the reviewer fetches the
// code of the result without the host.
func TestDeliverBundleStoresTheCodeOfTheResult(t *testing.T) {
	root := t.TempDir()
	source := filepath.Join(root, "source")
	workspace := filepath.Join(root, "workspace")
	if err := os.MkdirAll(source, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		t.Fatal(err)
	}
	gitInit(t, source)
	gitCommit(t, source, "base.txt", "base\n", "the base commit")

	clone := exec.Command("git", "clone", "-q", "file://"+source, workspace)
	if output, err := clone.CombinedOutput(); err != nil {
		t.Fatalf("the clone failed: %v: %s", err, output)
	}
	if err := os.WriteFile(filepath.Join(workspace, "work.txt"),
		[]byte("work\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	add := exec.Command("git", "add", "-A")
	add.Dir = workspace
	if output, err := add.CombinedOutput(); err != nil {
		t.Fatalf("the add failed: %v: %s", err, output)
	}
	commit := exec.Command("git", "-c", "user.name=taskmesh-runner",
		"-c", "user.email=runner@taskmesh", "commit", "-aqm", "the work")
	commit.Dir = workspace
	if output, err := commit.CombinedOutput(); err != nil {
		t.Fatalf("the commit failed: %v: %s", err, output)
	}
	head := exec.Command("git", "rev-parse", "HEAD")
	head.Dir = workspace
	output, err := head.Output()
	if err != nil {
		t.Fatalf("the head is not read: %v", err)
	}
	headSHA := strings.TrimSpace(string(output))

	var name, mediaType string
	var content []byte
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
		content, err = io.ReadAll(file)
		if err != nil {
			t.Errorf("read the content of the upload: %v", err)
			return
		}
		name = header.Filename
		mediaType = r.FormValue("media_type")
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"artifact-1","name":"result.bundle","size":10}`))
	}))
	defer server.Close()

	agent := &Agent{
		client: &client{baseURL: server.URL, http: server.Client()},
		logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	id, err := agent.deliverBundle(t.Context(), claimResult{
		Task: taskPayload{ID: "task-1"},
		Run:  runPayload{ID: "run-1", FencingToken: 3},
	}, workspace, headSHA)
	if err != nil {
		t.Fatalf("the bundle is not delivered: %v", err)
	}
	if id != "artifact-1" {
		t.Fatalf("the bundle has to be stored as an artifact: %s", id)
	}
	if name != "result.bundle" {
		t.Fatalf("the bundle has to be stored under its own name: %s", name)
	}
	if mediaType != "application/x-git-bundle" {
		t.Fatalf("the bundle has to be stored as a bundle: %s", mediaType)
	}
	if len(content) == 0 {
		t.Fatal("the bundle is empty")
	}

	// The bundle is a real bundle of the repository: the head of the result
	// is in it, and the base commit of the run is an ancestor of the head.
	path := filepath.Join(root, "result.bundle")
	if err := os.WriteFile(path, content, 0o644); err != nil {
		t.Fatal(err)
	}
	verify := exec.Command("git", "bundle", "verify", path)
	verify.Dir = workspace
	if output, err := verify.CombinedOutput(); err != nil {
		t.Fatalf("the bundle is not valid: %v: %s", err, output)
	}
	list := exec.Command("git", "bundle", "list-heads", path)
	list.Dir = workspace
	heads, err := list.Output()
	if err != nil {
		t.Fatalf("the heads of the bundle are not read: %v", err)
	}
	if !strings.Contains(string(heads), headSHA) {
		t.Fatalf("the bundle does not hold the head of the result: %s", heads)
	}
}
