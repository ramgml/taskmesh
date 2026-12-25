package githandoff_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/service/githandoff"
)

// gitRepoWithCommits creates a local Git repository with two commits and
// returns the directory plus the full SHAs of both commits.
func gitRepoWithCommits(t *testing.T) (string, string, string) {
	t.Helper()
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git is not installed")
	}
	dir := t.TempDir()
	run := func(args ...string) string {
		t.Helper()
		cmd := exec.Command("git", append([]string{"-C", dir}, args...)...)
		cmd.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=test", "GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=test", "GIT_COMMITTER_EMAIL=test@example.com",
		)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v\n%s", strings.Join(args, " "), err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run("init", "--quiet")
	if err := os.WriteFile(filepath.Join(dir, "file.txt"), []byte("one\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("add", "file.txt")
	run("commit", "--quiet", "-m", "first")
	base := run("rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(dir, "file.txt"), []byte("two\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	run("add", "file.txt")
	run("commit", "--quiet", "-m", "second")
	head := run("rev-parse", "HEAD")
	return dir, base, head
}

func TestFetchCommitAcceptsACommitOfTheSourceRemote(t *testing.T) {
	dir, _, head := gitRepoWithCommits(t)
	if err := githandoff.FetchCommit(context.Background(), dir, head); err != nil {
		t.Fatalf("FetchCommit: %v", err)
	}
}

func TestFetchCommitRejectsAMissingCommit(t *testing.T) {
	dir, _, _ := gitRepoWithCommits(t)
	missing := strings.Repeat("0", 40)
	if err := githandoff.FetchCommit(context.Background(), dir, missing); err == nil {
		t.Fatal("a missing commit must be rejected")
	}
}

func TestFetchCommitRejectsAMissingRemote(t *testing.T) {
	_, _, head := gitRepoWithCommits(t)
	if err := githandoff.FetchCommit(context.Background(), filepath.Join(t.TempDir(), "missing"), head); err == nil {
		t.Fatal("a missing remote must be rejected")
	}
}

func TestFetchCommitRequiresAFullSHA(t *testing.T) {
	dir, _, _ := gitRepoWithCommits(t)
	if err := githandoff.FetchCommit(context.Background(), dir, "abc"); err == nil {
		t.Fatal("a short SHA must be rejected")
	}
}
