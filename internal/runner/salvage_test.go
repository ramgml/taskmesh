package runner

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// artifactUpload is one artifact the fake server received.
type artifactUpload struct {
	Name      string
	MediaType string
}

// salvageReport is the failure report and the artifact uploads the fake
// server received.
type salvageReport struct {
	mu       sync.Mutex
	failures []map[string]any
	uploads  []artifactUpload
}

// server returns the fake server of the salvage tests.
//
// A failure and an artifact upload are recorded; every other request answers
// as a running task. The identifier of an artifact depends on its name, so a
// test can tell which file was delivered.
func (r *salvageReport) server(t *testing.T, artifactStatus int) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case strings.HasSuffix(req.URL.Path, "/fail"):
			var body map[string]any
			if err := json.NewDecoder(req.Body).Decode(&body); err != nil {
				t.Errorf("decode the failure: %v", err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			r.mu.Lock()
			r.failures = append(r.failures, body)
			r.mu.Unlock()
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"status":"failed"}`))
		case strings.Contains(req.URL.Path, "/artifacts"):
			name := ""
			mediaType := ""
			if err := req.ParseMultipartForm(1 << 20); err == nil {
				name = req.FormValue("name")
				mediaType = req.FormValue("media_type")
			}
			r.mu.Lock()
			r.uploads = append(r.uploads, artifactUpload{Name: name, MediaType: mediaType})
			r.mu.Unlock()
			if artifactStatus != http.StatusCreated {
				w.WriteHeader(artifactStatus)
				return
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"id":"artifact-%s"}`, name)
		default:
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"task":{"status":"running"}}`))
		}
	}))
}

// failure returns the first failure report of the server.
func (r *salvageReport) failure(t *testing.T) map[string]any {
	t.Helper()
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.failures) == 0 {
		t.Fatal("the server did not receive the failure report")
	}
	return r.failures[0]
}

// salvageFixture is a source repository, a result repository and a task with
// a Git handoff that fails in the executor.
type salvageFixture struct {
	root     string
	source   string
	result   string
	base     string
	agent    *Agent
	claim    claimResult
	reports  *salvageReport
	server   *httptest.Server
	executor string
}

// defaultSalvageScript is the executor of a failure that changes the
// workspace.
const defaultSalvageScript = "#!/usr/bin/env bash\necho work > work.txt\nexit 1\n"

// newSalvageFixture prepares the repositories and the runner of a salvage
// test.
func newSalvageFixture(t *testing.T, artifactStatus int) *salvageFixture {
	t.Helper()
	return newSalvageFixtureWithScript(t, artifactStatus, defaultSalvageScript)
}

// newSalvageFixtureWithScript prepares the fixture with a given executor
// script.
func newSalvageFixtureWithScript(t *testing.T, artifactStatus int, script string) *salvageFixture {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}

	root := t.TempDir()
	source := filepath.Join(root, "source")
	result := filepath.Join(root, "result.git")
	for _, directory := range []string{source, result} {
		if err := os.MkdirAll(directory, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	gitInit(t, source)
	gitCommit(t, source, "base.txt", "base\n", "the base commit")
	base := gitHead(t, source)

	bare := exec.Command("git", "init", "-q", "--bare", result)
	if output, err := bare.CombinedOutput(); err != nil {
		t.Fatalf("the result repository is not created: %v: %s", err, output)
	}

	executor := filepath.Join(root, "executor.sh")
	if err := os.WriteFile(executor, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}

	reports := &salvageReport{}
	server := reports.server(t, artifactStatus)
	t.Cleanup(server.Close)

	cfg := DefaultConfig()
	cfg.ServerURL = server.URL
	cfg.Token = "tm_test"
	cfg.WorkspaceRoot = filepath.Join(root, "workspaces")
	cfg.Executor = executor
	cfg.Isolation = "none"
	cfg.Timeout = Duration{30 * time.Second}
	cfg.ReportTimeout = Duration{30 * time.Second}
	cfg.HeartbeatInterval = Duration{time.Minute}
	cfg.LeaseSeconds = 300

	claim := claimResult{
		Claimed: true,
		Task:    taskPayload{ID: "task-1", Title: "the task"},
		Run:     runPayload{ID: "run-1", FencingToken: 1},
		Handoff: &handoffPayload{
			GitProfileID: "11111111-1111-1111-1111-111111111111",
			SourceRemote: "file://" + source,
			ResultRemote: "file://" + result,
			TargetBranch: "main",
			ResultRef:    "refs/heads/taskmesh/task-1/run-1",
			BaseCommit:   base,
		},
	}

	return &salvageFixture{
		root:     root,
		source:   source,
		result:   result,
		base:     base,
		agent:    New(cfg, slog.New(slog.NewTextHandler(io.Discard, nil))),
		claim:    claim,
		reports:  reports,
		server:   server,
		executor: executor,
	}
}

// TestFailedRunPublishesItsWork checks that a failed Git run publishes its
// commit under the result ref of the run and reports the salvage.
func TestFailedRunPublishesItsWork(t *testing.T) {
	f := newSalvageFixture(t, http.StatusCreated)

	if err := f.agent.execute(context.Background(), f.claim); err == nil {
		t.Fatal("the failed task is reported as a failure")
	}

	body := f.reports.failure(t)
	salvaged, ok := body["salvaged"].(map[string]any)
	if !ok {
		t.Fatalf("the failure carries no salvaged block: %v", body)
	}
	if salvaged["result_ref"] != f.claim.Handoff.ResultRef {
		t.Fatalf("result ref = %v", salvaged["result_ref"])
	}
	if salvaged["base_commit"] != f.base {
		t.Fatalf("base commit = %v", salvaged["base_commit"])
	}
	if salvaged["delivery"] != "remote" {
		t.Fatalf("delivery = %v", salvaged["delivery"])
	}

	head, _ := salvaged["head_commit"].(string)
	if len(head) != 40 {
		t.Fatalf("head commit = %q, want a full SHA", head)
	}
	if head == f.base {
		t.Fatal("the published head is the base commit")
	}

	// The commit is reachable in the result repository under the ref.
	command := exec.Command("git", "--git-dir", f.result, "rev-parse",
		f.claim.Handoff.ResultRef)
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("the result ref is not published: %v: %s", err, output)
	}
	if strings.TrimSpace(string(output)) != head {
		t.Fatalf("the result ref points to %s, want %s", output, head)
	}
}

// TestFailedRunFallsBackToTheBundle checks that an unreachable Git host does
// not lose the work of a failed run.
func TestFailedRunFallsBackToTheBundle(t *testing.T) {
	f := newSalvageFixture(t, http.StatusCreated)
	f.claim.Handoff.ResultRemote = "file://" + filepath.Join(f.root, "missing.git")

	if err := f.agent.execute(context.Background(), f.claim); err == nil {
		t.Fatal("the failed task is reported as a failure")
	}

	body := f.reports.failure(t)
	salvaged, ok := body["salvaged"].(map[string]any)
	if !ok {
		t.Fatalf("the failure carries no salvaged block: %v", body)
	}
	if salvaged["delivery"] != "bundle" {
		t.Fatalf("delivery = %v, want bundle", salvaged["delivery"])
	}
	if salvaged["bundle_artifact_id"] != "artifact-result.bundle" {
		t.Fatalf("bundle artifact = %v", salvaged["bundle_artifact_id"])
	}

	f.reports.mu.Lock()
	defer f.reports.mu.Unlock()
	for _, upload := range f.reports.uploads {
		if upload.Name != "result.bundle" {
			continue
		}
		if upload.MediaType != "application/x-git-bundle" {
			t.Fatalf("bundle media type = %q", upload.MediaType)
		}
		return
	}
	t.Fatal("the bundle of the result is not uploaded")
}

// TestFailedRunWithoutChangesPublishesNothing checks that a run that changes
// nothing is not salvaged: the task file of the runner must not count as the
// work of the task, and no empty commit is published.
func TestFailedRunWithoutChangesPublishesNothing(t *testing.T) {
	f := newSalvageFixtureWithScript(t, http.StatusCreated,
		"#!/usr/bin/env bash\nexit 1\n")

	if err := f.agent.execute(context.Background(), f.claim); err == nil {
		t.Fatal("the failed task is reported as a failure")
	}

	body := f.reports.failure(t)
	if _, ok := body["salvaged"]; ok {
		t.Fatalf("an unchanged workspace is salvaged: %v", body)
	}

	check := exec.Command("git", "--git-dir", f.result, "rev-parse",
		f.claim.Handoff.ResultRef)
	if output, err := check.CombinedOutput(); err == nil {
		t.Fatalf("the result ref is published: %s", output)
	}
}

// TestFailedPublicationDoesNotPreventTheReport checks that a broken salvage
// is best effort: the failure still reaches the server.
func TestFailedPublicationDoesNotPreventTheReport(t *testing.T) {
	f := newSalvageFixture(t, http.StatusInternalServerError)
	f.claim.Handoff.ResultRemote = "file://" + filepath.Join(f.root, "missing.git")

	if err := f.agent.execute(context.Background(), f.claim); err == nil {
		t.Fatal("the failed task is reported as a failure")
	}

	body := f.reports.failure(t)
	if _, ok := body["salvaged"]; ok {
		t.Fatalf("the failure carries a salvage that was not delivered: %v", body)
	}
}

// TestSalvageOfTheBaseCommitIsNotPublished checks that a run without work is
// not published: its head is the base commit.
func TestSalvageOfTheBaseCommitIsNotPublished(t *testing.T) {
	f := newSalvageFixture(t, http.StatusCreated)

	workspace := filepath.Join(f.root, "workspace")
	command := exec.Command("git", "clone", "-q", "file://"+f.source, workspace)
	if output, err := command.CombinedOutput(); err != nil {
		t.Fatalf("the clone failed: %v: %s", err, output)
	}

	salvaged, err := f.agent.publishSalvaged(context.Background(), f.claim,
		workspace, f.base)
	if err != nil {
		t.Fatalf("publishSalvaged: %v", err)
	}
	if salvaged != nil {
		t.Fatalf("the base commit is published: %+v", salvaged)
	}

	check := exec.Command("git", "--git-dir", f.result, "rev-parse",
		f.claim.Handoff.ResultRef)
	if output, err := check.CombinedOutput(); err == nil {
		t.Fatalf("the result ref is published: %s", output)
	}
}

// TestSalvageIsSkippedWithoutPublicationBudget checks that a short report
// deadline skips the publication and still delivers the failure report.
func TestSalvageIsSkippedWithoutPublicationBudget(t *testing.T) {
	f := newSalvageFixture(t, http.StatusCreated)
	f.agent.cfg.ReportTimeout = Duration{9 * time.Second}

	if err := f.agent.execute(context.Background(), f.claim); err == nil {
		t.Fatal("the failed task is reported as a failure")
	}

	body := f.reports.failure(t)
	if _, ok := body["salvaged"]; ok {
		t.Fatalf("the publication ran without a budget: %v", body)
	}

	check := exec.Command("git", "--git-dir", f.result, "rev-parse",
		f.claim.Handoff.ResultRef)
	if output, err := check.CombinedOutput(); err == nil {
		t.Fatalf("the result ref is published: %s", output)
	}
}

// TestSalvagePublicationBudget checks the budget of the whole publication:
// at most 60 seconds and at most the remaining report deadline minus the
// reserve of the archive and the failure report.
func TestSalvagePublicationBudget(t *testing.T) {
	cases := []struct {
		name       string
		timeout    time.Duration
		noDeadline bool
		ok         bool
		window     time.Duration
	}{
		{name: "a long report deadline is capped", timeout: 2 * time.Minute, ok: true, window: publicationTimeout},
		{name: "the reserve is fixed below the cap", timeout: 50 * time.Second, ok: true, window: 30 * time.Second},
		{name: "a short deadline keeps half for the report", timeout: 30 * time.Second, ok: true, window: 15 * time.Second},
		{name: "the reserve shrinks with the deadline", timeout: 12 * time.Second, ok: true, window: 6 * time.Second},
		{name: "a short deadline has no window", timeout: 2 * time.Second, ok: false},
		{name: "a deadline below the reserve has no window", timeout: time.Second, ok: false},
		{name: "a context without a deadline gets the cap", noDeadline: true, ok: true, window: publicationTimeout},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			ctx := context.Background()
			if !test.noDeadline {
				var cancel context.CancelFunc
				ctx, cancel = context.WithTimeout(ctx, test.timeout)
				defer cancel()
			}

			pubCtx, cancel, ok := salvagePublicationContext(ctx)
			if ok != test.ok {
				t.Fatalf("ok = %v, want %v", ok, test.ok)
			}
			if !ok {
				if pubCtx != nil || cancel != nil {
					t.Fatal("a skipped publication returned a context")
				}
				return
			}
			defer cancel()

			deadline, hasDeadline := pubCtx.Deadline()
			if !hasDeadline {
				t.Fatal("the publication context has no deadline")
			}
			window := time.Until(deadline)
			// The clock moves between the creation and the measurement.
			if window < test.window-200*time.Millisecond || window > test.window+200*time.Millisecond {
				t.Fatalf("window = %v, want %v", window, test.window)
			}
		})
	}
}

// gitShimDirectory creates a directory with a git shim. A push runs the given
// shell action; every other command is delegated to the real git.
func gitShimDirectory(t *testing.T, onPush string) string {
	t.Helper()
	realGit, err := exec.LookPath("git")
	if err != nil {
		t.Skip("git is not installed")
	}
	directory := t.TempDir()
	script := "#!/usr/bin/env bash\n" +
		"for arg in \"$@\"; do\n" +
		"  if [ \"$arg\" = push ]; then\n" +
		"    " + onPush + "\n" +
		"  fi\n" +
		"done\n" +
		"exec " + realGit + " \"$@\"\n"
	if err := os.WriteFile(filepath.Join(directory, "git"),
		[]byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	return directory
}

// uploaded reports whether an artifact with the name was uploaded.
func (r *salvageReport) uploaded(name string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, upload := range r.uploads {
		if upload.Name == name {
			return true
		}
	}
	return false
}

// TestSalvagedBundleSharesThePublicationBudget checks that a slow push
// cannot consume the whole publication window: the push is bounded by its
// own share, and the bundle is delivered on the rest of the same window.
func TestSalvagedBundleSharesThePublicationBudget(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	originalPath := os.Getenv("PATH")

	// prepare builds a workspace with a commit above the base commit.
	prepare := func(t *testing.T) (*salvageFixture, string, string) {
		t.Helper()
		f := newSalvageFixture(t, http.StatusCreated)
		workspace := filepath.Join(f.root, "workspace")
		clone := exec.Command("git", "clone", "-q", "file://"+f.source, workspace)
		if output, err := clone.CombinedOutput(); err != nil {
			t.Fatalf("the clone failed: %v: %s", err, output)
		}
		if err := os.WriteFile(filepath.Join(workspace, "work.txt"),
			[]byte("work\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		head, err := f.agent.commitWorkspace(context.Background(), workspace,
			f.claim, false, "task.json")
		if err != nil {
			t.Fatalf("commitWorkspace: %v", err)
		}
		return f, workspace, head
	}

	t.Run("a slow push leaves the rest of the window to the bundle", func(t *testing.T) {
		f, workspace, head := prepare(t)
		// The window is 14s: the push share is 7s, so the 8s sleep is
		// longer than the share but shorter than the window. Only the push
		// sub-budget (share minus the pipe wait) stops it. Shell exec
		// replaces the shim, so the killed process holds no pipe of its own.
		t.Setenv("PATH", gitShimDirectory(t, "exec sleep 8")+":"+originalPath)

		publication, cancel := context.WithTimeout(context.Background(), 14*time.Second)
		defer cancel()

		started := time.Now()
		salvaged, err := f.agent.publishSalvaged(publication, f.claim, workspace, head)
		elapsed := time.Since(started)
		if err != nil {
			t.Fatalf("publishSalvaged: %v", err)
		}
		if elapsed > 8*time.Second {
			t.Fatalf("the publication took %v, want at most the push share", elapsed)
		}
		if salvaged == nil || salvaged.Delivery != "bundle" {
			t.Fatalf("delivery = %+v, want bundle", salvaged)
		}
		if !f.reports.uploaded("result.bundle") {
			t.Fatal("the bundle is not uploaded")
		}
	})

	t.Run("a fast push failure delivers the bundle", func(t *testing.T) {
		f, workspace, head := prepare(t)
		f.claim.Handoff.ResultRemote = "file://" + filepath.Join(f.root, "missing.git")

		publication, cancel := context.WithTimeout(context.Background(), 14*time.Second)
		defer cancel()

		salvaged, err := f.agent.publishSalvaged(publication, f.claim, workspace, head)
		if err != nil {
			t.Fatalf("publishSalvaged: %v", err)
		}
		if salvaged == nil || salvaged.Delivery != "bundle" {
			t.Fatalf("delivery = %+v, want bundle", salvaged)
		}
		if !f.reports.uploaded("result.bundle") {
			t.Fatal("the bundle is not uploaded")
		}
	})
}

// TestSalvagedBundleDoesNotOutliveThePublicationContext checks the rejection
// at the first step: the bundle uses the context it is given, so an expired
// context fails the delivery instead of starting a new budget of its own.
func TestSalvagedBundleDoesNotOutliveThePublicationContext(t *testing.T) {
	f := newSalvageFixture(t, http.StatusCreated)

	workspace := filepath.Join(f.root, "workspace")
	clone := exec.Command("git", "clone", "-q", "file://"+f.source, workspace)
	if output, err := clone.CombinedOutput(); err != nil {
		t.Fatalf("the clone failed: %v: %s", err, output)
	}
	if err := os.WriteFile(filepath.Join(workspace, "work.txt"),
		[]byte("work\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	head, err := f.agent.commitWorkspace(context.Background(), workspace,
		f.claim, false, "task.json")
	if err != nil {
		t.Fatalf("commitWorkspace: %v", err)
	}

	expired, cancel := context.WithDeadline(context.Background(), time.Now().Add(-time.Second))
	defer cancel()

	if _, err := f.agent.deliverBundle(expired, f.claim, workspace, head); err == nil {
		t.Fatal("the bundle outlived the expired context")
	}
	if f.reports.uploaded("result.bundle") {
		t.Fatal("the bundle was uploaded after the context expired")
	}

	salvaged, err := f.agent.publishSalvaged(expired, f.claim, workspace, head)
	if err == nil {
		t.Fatalf("the publication outlived the expired context: %+v", salvaged)
	}
	if f.reports.uploaded("result.bundle") {
		t.Fatal("the bundle was uploaded after the context expired")
	}
}
