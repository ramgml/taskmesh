package githandoff

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

// FetchCommit checks that a commit can be fetched by its full SHA from the
// given remote.
//
// The check runs in a throw-away bare repository, so it never touches a
// working tree or changes a ref of the caller. It performs no long lived
// network setup and uses no TaskMesh stored credentials: the operator's Git
// environment is the only source of credentials (SPEC §26 GIT-002).
func FetchCommit(ctx context.Context, remote, commit string) error {
	remote = strings.TrimSpace(remote)
	if remote == "" {
		return fmt.Errorf("githandoff: source remote is empty")
	}
	if !IsFullSHA(commit) {
		return fmt.Errorf("githandoff: commit %q is not a full SHA", commit)
	}

	dir, err := os.MkdirTemp("", "taskmesh-fetch-*")
	if err != nil {
		return fmt.Errorf("githandoff: create temporary repository: %w", err)
	}
	defer func() { _ = os.RemoveAll(dir) }()

	if _, err := runGit(ctx, "init", "--bare", "--quiet", dir); err != nil {
		return fmt.Errorf("githandoff: initialize temporary repository: %w", err)
	}
	gitDir := "--git-dir=" + dir
	if _, err := runGit(ctx, gitDir, "fetch", "--no-tags", "--depth=1", remote, commit); err != nil {
		return fmt.Errorf("githandoff: fetch %s from %s: %w", commit, remote, err)
	}
	if _, err := runGit(ctx, gitDir, "cat-file", "-e", commit+"^{commit}"); err != nil {
		return fmt.Errorf("githandoff: fetched commit %s is not a commit: %w", commit, err)
	}
	return nil
}

// runGit executes one git command without interactive prompts.
func runGit(ctx context.Context, args ...string) ([]byte, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	var output bytes.Buffer
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Run(); err != nil {
		message := strings.TrimSpace(output.String())
		if len(message) > 600 {
			message = message[:600] + "..."
		}
		if message != "" {
			return output.Bytes(), fmt.Errorf("%w: %s", err, message)
		}
		return output.Bytes(), err
	}
	return output.Bytes(), nil
}
