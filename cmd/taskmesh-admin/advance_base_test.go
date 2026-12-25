//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/commands"
)

// cliGitRepo creates a local Git repository with two commits.
func cliGitRepo(t *testing.T) (string, string, string) {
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
	return dir, base, run("rev-parse", "HEAD")
}

func TestAdvanceBaseCLI(t *testing.T) {
	h := newHarness(t)
	dsn := dsnFor(t, h)
	bootstrapOperator(t, dsn)
	repo, base, head := cliGitRepo(t)

	var out bytes.Buffer
	if err := run([]string{"git-profile", "--dsn", dsn, "--project", "alpha",
		"--name", "default", "--source", repo, "--result", repo, "--branch", "main"}, &out); err != nil {
		t.Fatalf("git-profile: %v", err)
	}

	out.Reset()
	if err := run([]string{"create-task", "--dsn", dsn, "--project", "alpha",
		"--title", "git task", "--instructions", "brief",
		"--git-profile", "default", "--base-commit", base, "--json"}, &out); err != nil {
		t.Fatalf("create-task: %v", err)
	}
	var task domain.Task
	if err := json.Unmarshal(out.Bytes(), &task); err != nil {
		t.Fatalf("decode task: %v\n%s", err, out.String())
	}
	if task.GitProfileID == nil {
		t.Fatal("the task has no Git profile")
	}

	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pool.Close()

	var agentID domain.AgentID
	if err := pool.QueryRow(ctx,
		`SELECT id FROM agents WHERE project_id = $1 AND name = 'worker'`,
		task.ProjectID).Scan(&agentID); err != nil {
		t.Fatalf("read agent: %v", err)
	}

	runID := domain.NewRunID()
	resultRef := "refs/heads/taskmesh/" + string(task.ID) + "/" + string(runID)
	salvaged := domain.RunSalvaged{
		BaseCommit: base,
		HeadCommit: head,
		ResultRef:  resultRef,
		Delivery:   domain.GitDeliveryRemote,
	}
	rawSalvaged, err := json.Marshal(salvaged)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx,
		`INSERT INTO task_runs (
			id, task_id, task_revision, task_snapshot, agent_id, attempt,
			fencing_token, status, lease_expires_at, git_profile_id,
			source_remote, result_remote, target_branch, result_ref,
			base_commit, delivery, salvaged)
		 VALUES ($1, $2, $3, '{}'::jsonb, $4, 1, 1, 'failed', now(), $5,
		         $6, $6, 'main', $7, $8, 'remote', $9)`,
		runID, task.ID, task.Revision, agentID, *task.GitProfileID,
		repo, resultRef, base, rawSalvaged); err != nil {
		t.Fatalf("insert run: %v", err)
	}

	// Dry run first: it must validate and print the plan without changing
	// the task or consuming the request key.
	out.Reset()
	if err := run([]string{"advance-base", "--dsn", dsn, "--project", "alpha",
		string(task.ID), "--run", string(runID),
		"--expected-revision", "1", "--request-key", "cli-key",
		"--dry-run", "--json"}, &out); err != nil {
		t.Fatalf("advance-base dry run: %v", err)
	}
	var dry commands.AdvanceBaseResult
	if err := json.Unmarshal(out.Bytes(), &dry); err != nil {
		t.Fatalf("decode dry run: %v\n%s", err, out.String())
	}
	if !dry.DryRun || dry.NewBaseCommit != head || dry.Task.BaseCommit != base {
		t.Fatalf("dry run result = %+v", dry)
	}
	var storedBase string
	if err := pool.QueryRow(ctx,
		`SELECT base_commit FROM tasks WHERE id = $1`, task.ID).Scan(&storedBase); err != nil {
		t.Fatal(err)
	}
	if storedBase != base {
		t.Fatalf("dry run changed base to %q", storedBase)
	}

	out.Reset()
	if err := run([]string{"advance-base", "--dsn", dsn, "--project", "alpha",
		string(task.ID), "--run", string(runID),
		"--expected-revision", "1", "--request-key", "cli-key", "--json"}, &out); err != nil {
		t.Fatalf("advance-base: %v", err)
	}
	var applied commands.AdvanceBaseResult
	if err := json.Unmarshal(out.Bytes(), &applied); err != nil {
		t.Fatalf("decode result: %v\n%s", err, out.String())
	}
	if applied.OldBaseCommit != base || applied.NewBaseCommit != head ||
		applied.Task.BaseCommit != head || applied.Task.Revision != 2 {
		t.Fatalf("applied result = %+v", applied)
	}

	if err := run([]string{"advance-base", "--dsn", dsn, "--project", "alpha",
		string(task.ID), "--expected-revision", "1", "--request-key", "cli-2"}, &out); err == nil ||
		!strings.Contains(err.Error(), "--run") {
		t.Fatalf("missing --run must fail clearly, got %v", err)
	}
}
