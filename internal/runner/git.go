package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
)

// prepareRepository clones the source remote of the task into the workspace.
//
// A task with a Git profile works on a clone of the source repository: the
// executor receives a repository it can change, and the result is published
// under the result ref of the run (SPEC §26 GIT-001). The clone is shallow:
// the history is fetched only when the result is published.
func (a *Agent) prepareRepository(workspace string, claim claimResult) error {
	if claim.Handoff == nil || claim.Handoff.SourceRemote == "" {
		return nil
	}

	clone := exec.Command("git", "clone", "-q", "--depth", "1",
		claim.Handoff.SourceRemote, ".")
	clone.Dir = workspace
	if output, err := clone.CombinedOutput(); err != nil {
		return fmt.Errorf("runner: the clone of the source failed: %w: %s",
			err, strings.TrimSpace(string(output)))
	}

	base := claim.Handoff.BaseCommit
	if base == "" {
		return nil
	}

	// The base commit of the run is the state the task starts from. It is
	// fetched and checked out, so the result of the run carries it as an
	// ancestor.
	fetch := exec.Command("git", "fetch", "-q", "--depth", "1", "origin", base)
	fetch.Dir = workspace
	if output, err := fetch.CombinedOutput(); err != nil {
		return fmt.Errorf("runner: the base commit %s is not fetched: %w: %s",
			base, err, strings.TrimSpace(string(output)))
	}

	checkout := exec.Command("git", "checkout", "-q", base)
	checkout.Dir = workspace
	if output, err := checkout.CombinedOutput(); err != nil {
		return fmt.Errorf("runner: the base commit %s is not checked out: %w: %s",
			base, err, strings.TrimSpace(string(output)))
	}
	return nil
}

// buildResult builds the result of a finished task.
//
// A task with a Git profile gets a Git result: the runner commits the
// workspace and publishes the commit under the result ref the server issued.
// The server verifies the ref, the base commit and the format of the SHA,
// but it cannot prove the ancestry: the result stays self reported
// (SPEC §26 GIT-003).
func (a *Agent) buildResult(workspace string, claim claimResult,
	output executorOutput) (map[string]any, error) {

	result := map[string]any{
		"outcome": output.Outcome,
		"summary": output.Summary,
	}
	if len(output.Checks) > 0 {
		result["checks"] = output.Checks
	}

	if claim.Handoff == nil || claim.Handoff.ResultRef == "" {
		return result, nil
	}

	head, err := a.commitWorkspace(workspace, claim)
	if err != nil {
		return nil, err
	}
	if head == "" {
		return result, nil
	}

	if err := a.publish(workspace, claim, head); err != nil {
		return nil, err
	}

	a.logger.Info("the git result of the task is built",
		slog.String("result_ref", claim.Handoff.ResultRef),
		slog.String("base_commit", claim.Handoff.BaseCommit),
		slog.String("head_commit", head))

	result["git"] = map[string]any{
		"kind":           "git",
		"delivery":       claim.Handoff.Delivery,
		"git_profile_id": claim.Handoff.GitProfileID,
		"base_commit":    claim.Handoff.BaseCommit,
		"head_commit":    head,
		"result_ref":     claim.Handoff.ResultRef,
		"target_branch":  claim.Handoff.TargetBranch,
		"verification":   "runner_attested",
	}
	return result, nil
}

// commitWorkspace commits the changes of the workspace.
//
// The commit is created in the workspace, so the source of the work stays
// with the executor.
func (a *Agent) commitWorkspace(workspace string, claim claimResult) (string, error) {
	if _, err := os.Stat(filepath.Join(workspace, ".git")); err != nil {
		// The executor works without a repository: the result is reported
		// without a Git result.
		return "", nil
	}

	// The files of the agent are diagnostics, not the result of the task:
	// they stay out of the commit.
	commands := [][]string{
		{"git", "add", "-A", "--", ".", ":(exclude)agent.log", ":(exclude)report.md"},
		{"git", "-c", "user.name=taskmesh-runner", "-c", "user.email=runner@taskmesh",
			"commit", "--allow-empty", "-m", "taskmesh: " + claim.Task.Title},
		{"git", "rev-parse", "HEAD"},
	}
	for _, arguments := range commands {
		command := exec.Command(arguments[0], arguments[1:]...)
		command.Dir = workspace
		output, err := command.CombinedOutput()
		if err != nil {
			return "", fmt.Errorf("runner: %s failed: %w: %s",
				arguments[0], err, strings.TrimSpace(string(output)))
		}
		if arguments[0] == "git" && arguments[1] == "rev-parse" {
			return strings.TrimSpace(string(output)), nil
		}
	}
	return "", nil
}

// publish pushes the commit of the workspace to the result ref.
func (a *Agent) publish(workspace string, claim claimResult, head string) error {
	remote := a.cfg.PublishRemote
	if remote == "" {
		remote = claim.Handoff.ResultRemote
	}
	if remote == "" {
		return nil
	}

	// A shallow clone cannot be pushed: the remote refuses the update
	// ("shallow update not allowed"). The history of the workspace is
	// fetched before the publication, so the result carries the base commit
	// the server verifies.
	if err := unshallowWorkspace(workspace); err != nil {
		return err
	}

	command := exec.Command("git", "push", remote, head+":"+claim.Handoff.ResultRef)
	command.Dir = workspace
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("runner: the publication failed: %w: %s",
			err, strings.TrimSpace(string(output)))
	}
	return nil
}

// unshallowWorkspace fetches the full history of a shallow workspace.
//
// The remote of the workspace is the source of the task, so the history is
// available locally and the fetch needs no network.
func unshallowWorkspace(workspace string) error {
	command := exec.Command("git", "rev-parse", "--is-shallow-repository")
	command.Dir = workspace
	output, err := command.CombinedOutput()
	if err != nil {
		return fmt.Errorf("runner: read the depth of the workspace: %w: %s",
			err, strings.TrimSpace(string(output)))
	}
	if strings.TrimSpace(string(output)) != "true" {
		return nil
	}

	fetch := exec.Command("git", "fetch", "--unshallow", "origin")
	fetch.Dir = workspace
	if output, err := fetch.CombinedOutput(); err != nil {
		return fmt.Errorf("runner: the history of the workspace is not fetched: %w: %s",
			err, strings.TrimSpace(string(output)))
	}
	return nil
}

// bytesReader returns a reader over the payload of the executor.
func bytesReader(payload []byte) *strings.Reader {
	return strings.NewReader(string(payload))
}

// trimJSON returns the JSON object of an output of the executor.
//
// The executor may print progress lines before its answer, so the last JSON
// object of the output is used.
func trimJSON(output []byte) []byte {
	text := strings.TrimSpace(string(output))
	start := strings.Index(text, "{")
	end := strings.LastIndex(text, "}")
	if start < 0 || end < start {
		return output
	}
	return []byte(text[start : end+1])
}

// randomSuffix returns a short random suffix of a request key.
func randomSuffix() string {
	buffer := make([]byte, 4)
	if _, err := rand.Read(buffer); err != nil {
		return "0000"
	}
	return hex.EncodeToString(buffer)
}

// ensure the context import stays used by the helpers of the package.
var _ = context.Background
