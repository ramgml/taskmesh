package runner

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// gitInit creates a repository with one commit.
// TestCommitWorkspaceExcludesIgnoredDiagnostics checks that an ignored
// agent.log does not break the commit of the workspace.
func TestCommitWorkspaceExcludesIgnoredDiagnostics(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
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
	if err := os.WriteFile(filepath.Join(source, ".gitignore"), []byte("*.log\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	gitCommit(t, source, "base.txt", "base\n", "the base commit")
	clone := exec.Command("git", "clone", "-q", "file://"+source, workspace)
	if output, err := clone.CombinedOutput(); err != nil {
		t.Fatalf("the clone failed: %v: %s", err, output)
	}
	for name, content := range map[string]string{
		"work.txt":  "work\n",
		"agent.log": "log\n",
		"report.md": "report\n",
		"task.json": "{}\n",
	} {
		if err := os.WriteFile(filepath.Join(workspace, name), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	agent := &Agent{}
	head, err := agent.commitWorkspace(context.Background(), workspace, claimResult{
		Task: taskPayload{ID: "task-1", Title: "the task"},
		Run:  runPayload{ID: "run-1"},
	}, true)
	if err != nil {
		t.Fatalf("the workspace is not committed: %v", err)
	}
	files := exec.Command("git", "show", "--name-only", "--pretty=format:", head)
	files.Dir = workspace
	output, err := files.CombinedOutput()
	if err != nil {
		t.Fatalf("the files of the commit are not read: %v: %s", err, output)
	}
	for _, name := range []string{"agent.log", "report.md", "task.json"} {
		if strings.Contains(string(output), name) {
			t.Fatalf("the diagnostics %s are in the commit: %s", name, output)
		}
	}
	if !strings.Contains(string(output), "work.txt") {
		t.Fatalf("the work of the task is not in the commit: %s", output)
	}
}

func gitInit(t *testing.T, directory string) {
	t.Helper()
	commands := [][]string{
		{"git", "init", "-q", "-b", "main"},
		{"git", "config", "user.name", "test"},
		{"git", "config", "user.email", "test@taskmesh"},
		{"config", "commit.gpgsign", "false"},
	}
	for _, arguments := range commands {
		if arguments[0] == "config" {
			arguments = append([]string{"git"}, arguments...)
		}
		command := exec.Command(arguments[0], arguments[1:]...)
		command.Dir = directory
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("%v failed: %v: %s", arguments, err, output)
		}
	}
}

// gitCommit writes a file and commits it.
func gitCommit(t *testing.T, directory, name, content, message string) {
	t.Helper()
	path := filepath.Join(directory, name)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, arguments := range [][]string{
		{"git", "add", "-A"},
		// The identity is passed explicitly: a clone does not copy the
		// local configuration of the source repository, and the global
		// identity of the machine is not a part of the test environment.
		{"git", "-c", "user.name=test", "-c", "user.email=test@taskmesh",
			"-c", "commit.gpgsign=false", "commit", "-q", "-m", message},
	} {
		command := exec.Command(arguments[0], arguments[1:]...)
		command.Dir = directory
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("%v failed: %v: %s", arguments, err, output)
		}
	}
}

// TestUnshallowWorkspaceFetchesTheHistory checks that a shallow workspace
// gets its history: the remote refuses the push of a shallow clone with
// "shallow update not allowed", and the result of the task would be lost.
func TestUnshallowWorkspaceFetchesTheHistory(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}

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
	gitCommit(t, source, "second.txt", "second\n", "the second commit")

	// The workspace is a shallow clone of the source.
	clone := exec.Command("git", "clone", "-q", "--depth", "1",
		"file://"+source, workspace)
	if output, err := clone.CombinedOutput(); err != nil {
		t.Fatalf("the clone failed: %v: %s", err, output)
	}

	depth := exec.Command("git", "rev-parse", "--is-shallow-repository")
	depth.Dir = workspace
	output, err := depth.CombinedOutput()
	if err != nil {
		t.Fatalf("the depth of the workspace is not read: %v: %s", err, output)
	}
	if strings.TrimSpace(string(output)) != "true" {
		t.Fatalf("the workspace is not shallow: %q", output)
	}

	if err := unshallowWorkspace(context.Background(), workspace); err != nil {
		t.Fatalf("the history is not fetched: %v", err)
	}

	depth = exec.Command("git", "rev-parse", "--is-shallow-repository")
	depth.Dir = workspace
	output, err = depth.CombinedOutput()
	if err != nil {
		t.Fatalf("the depth of the workspace is not read: %v: %s", err, output)
	}
	if strings.TrimSpace(string(output)) != "false" {
		t.Fatalf("the workspace is still shallow: %q", output)
	}

	// The push of the workspace into a bare remote has to succeed now.
	remote := filepath.Join(root, "remote.git")
	init := exec.Command("git", "init", "-q", "--bare", remote)
	if output, err := init.CombinedOutput(); err != nil {
		t.Fatalf("the remote is not created: %v: %s", err, output)
	}
	gitCommit(t, workspace, "work.txt", "work\n", "the work of the task")
	push := exec.Command("git", "push", "-q", remote, "HEAD:refs/heads/work")
	push.Dir = workspace
	if output, err := push.CombinedOutput(); err != nil {
		t.Fatalf("the publication of the workspace failed: %v: %s", err, output)
	}
}

// TestUnshallowWorkspaceKeepsTheFullRepository checks that the history of a
// workspace that is not shallow is left alone.
func TestUnshallowWorkspaceKeepsTheFullRepository(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}

	workspace := t.TempDir()
	gitInit(t, workspace)
	gitCommit(t, workspace, "file.txt", "content\n", "the commit")

	if err := unshallowWorkspace(context.Background(), workspace); err != nil {
		t.Fatalf("the history of a full workspace is not kept: %v", err)
	}

	count := exec.Command("git", "rev-list", "--count", "HEAD")
	count.Dir = workspace
	output, err := count.CombinedOutput()
	if err != nil {
		t.Fatalf("the commits of the workspace are not counted: %v: %s", err, output)
	}
	if strings.TrimSpace(string(output)) != "1" {
		t.Fatalf("the commits of the workspace changed: %q", output)
	}
}

// TestCollectEntriesSkipsTheDependencies checks that the dependencies of the
// project are not a part of the archive of the workspace: the archive has to
// stay small enough to be uploaded.
func TestCollectEntriesSkipsTheDependencies(t *testing.T) {
	root := t.TempDir()
	files := []string{
		"apps/daemon/src/main.ts",
		"node_modules/pkg/index.js",
		"apps/extension/node_modules/dep/index.js",
		"dist/bundle.js",
		"coverage/lcov.info",
		".git/config",
		"packages/core/src/index.ts",
	}
	for _, name := range files {
		path := filepath.Join(root, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("content\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	entries, err := collectEntries(root)
	if err != nil {
		t.Fatalf("the workspace is not read: %v", err)
	}

	kept := map[string]bool{}
	for _, entry := range entries {
		kept[entry.name] = true
	}
	for _, name := range []string{"apps/daemon/src/main.ts", "packages/core/src/index.ts"} {
		if !kept[name] {
			t.Fatalf("the file %q is not a part of the archive", name)
		}
	}
	for _, name := range []string{
		"node_modules/pkg/index.js",
		"apps/extension/node_modules/dep/index.js",
		"dist/bundle.js",
		"coverage/lcov.info",
		".git/config",
	} {
		if kept[name] {
			t.Fatalf("the file %q is a part of the archive", name)
		}
	}
}

// TestConfigRejectsTheReportTimeoutOfTheTask checks that the report of the
// outcome cannot outlive the deadline of the task: a report without a
// deadline of its own never reaches the server.
func TestConfigRejectsTheReportTimeoutOfTheTask(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	content := `{"server_url":"http://127.0.0.1:8090","token":"t",` +
		`"executor":"/bin/true","timeout":"30m","report_timeout":"30m"}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadConfig(path); err == nil {
		t.Fatal("the configuration with the report timeout of the task is accepted")
	}
}

// TestConfigKeepsTheReportTimeoutOfTheTask checks that a report timeout
// shorter than the deadline of the task is accepted.
func TestConfigKeepsTheReportTimeoutOfTheTask(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.json")
	content := `{"server_url":"http://127.0.0.1:8090","token":"t",` +
		`"executor":"/bin/true","timeout":"30m","report_timeout":"2m"}`
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := LoadConfig(path)
	if err != nil {
		t.Fatalf("the configuration is rejected: %v", err)
	}
	if config.ReportTimeout.Duration.String() != "2m0s" {
		t.Fatalf("the report timeout is %v", config.ReportTimeout.Duration)
	}
}

// TestPrepareRepositoryClonesTheSource checks that a task with a Git profile
// receives a clone of the source repository: the agent has to change the code
// of the repository, not an empty directory.
func TestPrepareRepositoryClonesTheSource(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}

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
	base := gitHead(t, source)
	gitCommit(t, source, "second.txt", "second\n", "the second commit")

	agent := &Agent{}
	claim := claimResult{Handoff: &handoffPayload{
		GitProfileID: "profile",
		SourceRemote: "file://" + source,
		ResultRemote: "file://" + source,
		TargetBranch: "main",
		ResultRef:    "refs/heads/taskmesh/task/run",
		BaseCommit:   base,
	}}

	if err := agent.prepareRepository(workspace, claim); err != nil {
		t.Fatalf("the source is not cloned: %v", err)
	}

	// The base commit of the run is checked out: the result of the run has
	// it as an ancestor.
	if head := gitHead(t, workspace); head != base {
		t.Fatalf("the workspace is at %s, the base commit is %s", head, base)
	}
	if _, err := os.Stat(filepath.Join(workspace, "base.txt")); err != nil {
		t.Fatalf("the files of the source are missing: %v", err)
	}
}

// TestPrepareRepositoryIgnoresATaskWithoutAProfile checks that a task
// without a Git profile keeps an empty workspace.
func TestPrepareRepositoryIgnoresATaskWithoutAProfile(t *testing.T) {
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		t.Fatal(err)
	}
	agent := &Agent{}
	if err := agent.prepareRepository(workspace, claimResult{}); err != nil {
		t.Fatalf("the workspace of a task without a profile is prepared: %v", err)
	}
	entries, err := os.ReadDir(workspace)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("the workspace of a task without a profile is not empty: %v", entries)
	}
}

// gitHead returns the commit the directory is at.
func gitHead(t *testing.T, directory string) string {
	t.Helper()
	command := exec.Command("git", "rev-parse", "HEAD")
	command.Dir = directory
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("the head of %s is not read: %v: %s", directory, err, output)
	}
	return strings.TrimSpace(string(output))
}

// TestCommitWorkspaceKeepsTheDiagnosticsOutOfTheCommit checks that the files
// of the agent are not part of the published result: the commit carries the
// work of the task, not the log of the agent.
func TestCommitWorkspaceKeepsTheDiagnosticsOutOfTheCommit(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}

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
	// The agent leaves the work of the task in the working tree.
	if err := os.WriteFile(filepath.Join(workspace, "work.txt"),
		[]byte("work\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(workspace, "agent.log"),
		[]byte("the diagnostics of the agent\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	agent := &Agent{}
	head, err := agent.commitWorkspace(context.Background(), workspace, claimResult{
		Task: taskPayload{ID: "task-1", Title: "the task"},
		Run:  runPayload{ID: "run-1"},
	}, true)
	if err != nil {
		t.Fatalf("the workspace is not committed: %v", err)
	}
	if head == "" {
		t.Fatal("the commit of the workspace is empty")
	}

	files := exec.Command("git", "show", "--name-only", "--pretty=format:", head)
	files.Dir = workspace
	output, err := files.CombinedOutput()
	if err != nil {
		t.Fatalf("the files of the commit are not read: %v: %s", err, output)
	}
	if strings.Contains(string(output), "agent.log") {
		t.Fatalf("the diagnostics of the agent are in the commit: %s", output)
	}
	if !strings.Contains(string(output), "work.txt") {
		t.Fatalf("the work of the task is not in the commit: %s", output)
	}
}
