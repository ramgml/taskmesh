package runner

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"time"
)

// publicationTimeout is the upper bound of the whole salvage window
// (SPEC §26 GIT-011) and the per-step bound of the successful publication
// path, which has no reserve of its own (SPEC §26 GIT-003, GIT-009).
const publicationTimeout = 60 * time.Second

// publicationPushTimeout bounds the share of the push inside the salvage
// window: no more than half of the window and no more than 30 seconds. A
// slow result host therefore cannot leave the bundle fallback without time.
const publicationPushTimeout = 30 * time.Second

// publicationReserve is the part of the report deadline that the archive and
// the failure report need. The publication of a salvage never consumes it.
const publicationReserve = 20 * time.Second

// publicationMinimum is the shortest publication window that is worth
// starting: a smaller window would only delay the failure report.
const publicationMinimum = 5 * time.Second

// publicationWaitDelay bounds the wait for the pipes of a killed network git
// command. The direct child dies with the context, but git-remote-https may
// hold the pipe, and CombinedOutput waits for EOF.
const publicationWaitDelay = 5 * time.Second

// errNoPushBudget reports that the push share of the salvage does not cover
// the pipe wait, so the work is delivered as a bundle instead.
var errNoPushBudget = errors.New("runner: the push of the salvage has no time budget")

// errNoBundleBudget reports that the rest of the salvage window does not
// cover the pipe wait and the minimum bundle step.
var errNoBundleBudget = errors.New("runner: the bundle of the salvage has no time budget")

// errNoDelivery reports that the run has no remote to publish to.
//
// The caller must not claim a remote delivery: nothing was published
// (SPEC §26 GIT-001).
var errNoDelivery = errors.New("runner: the run has no result remote")

// salvagedResult is the Git work of a failed run that the runner published.
//
// The block travels in the failure report. The server stores it apart from
// the result: the salvage is not an accepted result (SPEC §26 GIT-011).
type salvagedResult struct {
	BaseCommit       string `json:"base_commit"`
	HeadCommit       string `json:"head_commit"`
	ResultRef        string `json:"result_ref"`
	Delivery         string `json:"delivery"`
	BundleArtifactID string `json:"bundle_artifact_id,omitempty"`
}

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

// salvageGit publishes the work of a failed run under the result ref of the
// run.
//
// The archive of a failed workspace holds no history, so the next attempt of
// the task would start from the base commit and lose the work of this
// attempt. A Git task therefore commits the workspace and publishes the
// commit, exactly like a successful run; the result is not accepted, it only
// stays reachable (SPEC §26 GIT-011).
//
// The publication is best effort: a broken workspace or an unreachable host
// is logged and the failure report is sent without the block.
func (a *Agent) salvageGit(ctx context.Context, claim claimResult,
	workspace string) *salvagedResult {

	if claim.Handoff == nil || claim.Handoff.ResultRef == "" {
		return nil
	}
	// The whole publication — detection, commit, push and bundle — shares
	// one budget: the report deadline minus the reserve of the archive and
	// the failure report. A short deadline skips the publication, so the
	// report is never lost (SPEC §26 GIT-011).
	pubCtx, cancelPublication, ok := salvagePublicationContext(ctx)
	if !ok {
		a.logger.Info("the salvage of the failed run has no time budget",
			slog.String("run_id", claim.Run.ID))
		return nil
	}
	defer cancelPublication()

	changed, err := workspaceChanged(pubCtx, workspace)
	if err != nil {
		a.logger.Error("the salvage of the failed run is impossible",
			slog.String("run_id", claim.Run.ID),
			slog.String("error", err.Error()))
		return nil
	}
	if !changed {
		return nil
	}

	// The salvage commit is not empty: a workspace without changes is not
	// committed and not published (SPEC §26 GIT-011).
	head, err := a.commitWorkspace(pubCtx, workspace, claim, false, "task.json")
	if err != nil {
		a.logger.Error("the work of the failed run is not committed",
			slog.String("run_id", claim.Run.ID),
			slog.String("error", err.Error()))
		return nil
	}

	salvaged, err := a.publishSalvaged(pubCtx, claim, workspace, head)
	if err != nil {
		a.logger.Error("the work of the failed run is not published",
			slog.String("run_id", claim.Run.ID),
			slog.String("error", err.Error()))
		return nil
	}
	if salvaged != nil {
		a.logger.Info("the work of the failed run is published",
			slog.String("run_id", claim.Run.ID),
			slog.String("result_ref", salvaged.ResultRef),
			slog.String("head_commit", salvaged.HeadCommit),
			slog.String("delivery", salvaged.Delivery))
	}
	return salvaged
}

// publishSalvaged pushes the head of a failed run to the result ref of the
// run. A result that does not move from the base commit is not published.
//
// The push and the bundle share the budget of ctx: the bundle never gets a
// new deadline beyond the one the push already used (SPEC §26 GIT-011).
func (a *Agent) publishSalvaged(ctx context.Context, claim claimResult,
	workspace string, head string) (*salvagedResult, error) {

	if head == "" || head == claim.Handoff.BaseCommit {
		return nil, nil
	}

	delivery := "remote"
	bundleID := ""

	// The push gets at most half of the window, and its command budget
	// reserves the wait delay. When the share does not cover the wait, the
	// push is not started at all: the bundle gets the remainder. The bundle
	// then runs on the rest of the same context and creates no new deadline.
	wall := publicationTimeout
	if deadline, ok := ctx.Deadline(); ok {
		wall = time.Until(deadline)
	}
	pushShare := publicationPushTimeout
	if half := wall / 2; half < pushShare {
		pushShare = half
	}
	pushCommand := pushShare - publicationWaitDelay
	pushErr := errNoPushBudget
	if pushCommand > 0 {
		pushCtx, cancelPush := context.WithTimeout(ctx, pushCommand)
		pushErr = a.publish(pushCtx, workspace, claim, head)
		cancelPush()
	} else {
		a.logger.Info("the push of the failed run has no time budget, "+
			"the bundle carries the work",
			slog.String("run_id", claim.Run.ID))
	}
	if pushErr != nil {
		// The host did not take the commit: the same fallback as a
		// successful run keeps the work reachable. The bundle uses the
		// remaining budget of the publication, not a new one.
		bundleCtx, cancelBundle, bundleErr := bundlePublicationContext(ctx)
		if bundleErr != nil {
			return nil, fmt.Errorf("runner: the salvage failed: %w; "+
				"the bundle of the result is not delivered: %v", pushErr, bundleErr)
		}
		id, bundleErr := a.deliverBundle(bundleCtx, claim, workspace, head)
		cancelBundle()
		if bundleErr != nil {
			return nil, fmt.Errorf("runner: the salvage failed: %w; "+
				"the bundle of the result is not delivered: %v", pushErr, bundleErr)
		}
		delivery = "bundle"
		bundleID = id
	}
	return &salvagedResult{
		BaseCommit:       claim.Handoff.BaseCommit,
		HeadCommit:       head,
		ResultRef:        claim.Handoff.ResultRef,
		Delivery:         delivery,
		BundleArtifactID: bundleID,
	}, nil
}

// salvagePublicationContext returns the window of the whole salvage
// publication of a failed run.
//
// The window is the remaining deadline of the report minus the reserve of the
// archive and the failure report, but no more than publicationTimeout. The
// publication steps subtract publicationWaitDelay from their own command
// budgets, so every step together with its wait delay stays inside the
// window. A deadline without a usable window skips the publication: the
// report goes out without the salvage (SPEC §26 GIT-011).
func salvagePublicationContext(ctx context.Context) (context.Context, context.CancelFunc, bool) {
	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		ctx, cancel := context.WithTimeout(ctx, publicationTimeout)
		return ctx, cancel, true
	}

	remaining := time.Until(deadline)
	reserve := publicationReserve
	if half := remaining / 2; half < reserve {
		reserve = half
	}
	window := remaining - reserve
	if window < publicationMinimum || remaining <= reserve {
		return nil, nil, false
	}
	if window > publicationTimeout {
		window = publicationTimeout
	}
	ctx, cancel := context.WithTimeout(ctx, window)
	return ctx, cancel, true
}

// bundlePublicationContext returns the command budget of the bundle step.
//
// The bundle uses the remainder of the publication window and creates no new
// deadline for the network git helper: the pipe wait is always subtracted
// from that remainder. A remainder of at most the wait plus the minimum step
// has no budget, and the bundle is not started. A parent without a deadline
// falls back to the step's own limit; that is not a remainder of a window.
func bundlePublicationContext(ctx context.Context) (context.Context, context.CancelFunc, error) {
	deadline, ok := ctx.Deadline()
	if !ok {
		stepCtx, cancel := context.WithTimeout(ctx, publicationTimeout-publicationWaitDelay)
		return stepCtx, cancel, nil
	}
	remaining := time.Until(deadline)
	if remaining <= publicationWaitDelay+publicationMinimum {
		return nil, nil, errNoBundleBudget
	}
	ctx, cancel := context.WithTimeout(ctx, remaining-publicationWaitDelay)
	return ctx, cancel, nil
}

// publicationContext bounds one step of the successful publication path:
// the remaining report deadline, but no more than publicationTimeout. The
// steps of the successful path have no reserve of their own and are not part
// of the salvage window (SPEC §26 GIT-011).
func publicationContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := publicationTimeout
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < timeout {
			timeout = remaining
		}
	}
	if timeout <= 0 {
		timeout = time.Millisecond
	}
	return context.WithTimeout(ctx, timeout)
}

// workspaceChanged reports whether the workspace has changes to commit.
//
// The diagnostics of the runner are not a part of the result, so their files
// are ignored: the task file of the executor, the log and the report of the
// agent. The runner writes the task file into the workspace itself, and an
// untracked task file must not make an unchanged workspace look dirty.
func workspaceChanged(ctx context.Context, workspace string) (bool, error) {
	command := exec.CommandContext(ctx, "git", "status", "--porcelain", "--",
		".", ":(exclude)task.json", ":(exclude)agent.log", ":(exclude)report.md")
	command.Dir = workspace
	output, err := command.CombinedOutput()
	if err != nil {
		return false, fmt.Errorf("runner: read the state of the workspace: %w: %s",
			err, strings.TrimSpace(string(output)))
	}
	// Any line of the porcelain output is a real change: the pathspec
	// already removed the diagnostics. The output is not parsed further:
	// a rename has two paths and no fixed column.
	return strings.TrimSpace(string(output)) != "", nil
}

// buildResult builds the result of a finished task.
//
// A task with a Git profile gets a Git result: the runner commits the
// workspace and publishes the commit under the result ref the server issued.
// The server verifies the ref, the base commit and the format of the SHA,
// but it cannot prove the ancestry: the result stays self reported
// (SPEC §26 GIT-003).
func (a *Agent) buildResult(ctx context.Context, workspace string, claim claimResult,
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

	head, err := a.commitWorkspace(ctx, workspace, claim, true)
	if err != nil {
		return nil, err
	}
	if head == "" {
		return result, nil
	}

	delivery := claim.Handoff.Delivery
	if delivery == "" {
		delivery = "remote"
	}
	bundleID := ""

	// The push and the bundle fallback get separate budgets: a slow push
	// must not leave the fallback without time to upload the bundle.
	pushCtx, cancelPush := publicationContext(ctx)
	err = a.publish(pushCtx, workspace, claim, head)
	cancelPush()
	if err != nil {
		// The git host did not take the commit: the result is delivered as
		// a bundle of the same commit. The reviewer fetches the code from
		// the bundle, so the work of the task does not depend on the host.
		bundleCtx, cancelBundle := publicationContext(ctx)
		id, bundleErr := a.deliverBundle(bundleCtx, claim, workspace, head)
		cancelBundle()
		if bundleErr != nil {
			return nil, fmt.Errorf("runner: the publication failed: %w; "+
				"the bundle of the result is not delivered: %v", err, bundleErr)
		}
		delivery = "bundle"
		bundleID = id
		a.logger.Info("the result is delivered as a bundle",
			slog.String("result_ref", claim.Handoff.ResultRef),
			slog.String("head_commit", head),
			slog.String("artifact_id", bundleID),
			slog.String("error", err.Error()))
	}

	a.logger.Info("the git result of the task is built",
		slog.String("result_ref", claim.Handoff.ResultRef),
		slog.String("base_commit", claim.Handoff.BaseCommit),
		slog.String("head_commit", head),
		slog.String("delivery", delivery))

	git := map[string]any{
		"kind":           "git",
		"delivery":       delivery,
		"git_profile_id": claim.Handoff.GitProfileID,
		"base_commit":    claim.Handoff.BaseCommit,
		"head_commit":    head,
		"result_ref":     claim.Handoff.ResultRef,
		"target_branch":  claim.Handoff.TargetBranch,
		"verification":   "runner_attested",
	}
	if bundleID != "" {
		git["bundle_artifact_id"] = bundleID
	}
	result["git"] = git
	return result, nil
}

// deliverBundle builds a bundle of the result of the task and stores it as
// an artifact of the run.
//
// The bundle holds the history of the workspace, so the base commit of the
// run is an ancestor of the head of the result. The reviewer fetches the code
// from the bundle, so the result of the task does not depend on the git host.
func (a *Agent) deliverBundle(ctx context.Context, claim claimResult,
	workspace string, head string) (string, error) {

	// A bundle of a shallow repository holds no history: the base commit of
	// the run would not be an ancestor of the head of the result. The
	// fetch uses the source remote of the clone.
	if err := unshallowWorkspace(ctx, workspace); err != nil {
		return "", err
	}

	// A bundle holds refs, not bare commits: the head of the result gets a
	// temporary ref, so the bundle is not empty. The ref is removed right
	// after the bundle is built.
	const bundleRef = "refs/taskmesh/result"
	if err := runGit(ctx, workspace, "update-ref", bundleRef, head); err != nil {
		return "", err
	}
	defer func() { _ = runGit(ctx, workspace, "update-ref", "-d", bundleRef) }()

	path := filepath.Join(workspace, ".taskmesh-result.bundle")
	defer func() { _ = os.Remove(path) }()

	// The bundle command is local: it spawns no remote helper, so it needs
	// no wait delay for a pipe held by a network child.
	command := exec.CommandContext(ctx, "git", "bundle", "create", path, bundleRef)
	command.Dir = workspace
	if output, err := command.CombinedOutput(); err != nil {
		return "", fmt.Errorf("runner: the bundle of the result is not built: %w: %s",
			err, strings.TrimSpace(string(output)))
	}

	content, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("runner: read the bundle of the result: %w", err)
	}
	if len(content) == 0 {
		return "", fmt.Errorf("runner: the bundle of the result is empty")
	}

	artifact, err := a.client.uploadArtifact(ctx, claim.Run.ID,
		"result.bundle", "application/x-git-bundle", content, claim.Run.FencingToken)
	if err != nil {
		return "", fmt.Errorf("runner: upload the bundle of the result: %w", err)
	}
	return artifact.ID, nil
}

// commitWorkspace commits the changes of the workspace.
//
// The commit is created in the workspace, so the source of the work stays
// with the executor. The diagnostics of the runner are excluded from the
// commit: they are not the result of the task. An empty commit is made only
// on request: the salvage of a workspace without changes is not a commit
// (SPEC §26 GIT-011).
func (a *Agent) commitWorkspace(ctx context.Context, workspace string, claim claimResult,
	allowEmpty bool, excludes ...string) (string, error) {

	if _, err := os.Stat(filepath.Join(workspace, ".git")); err != nil {
		// The executor works without a repository: the result is reported
		// without a Git result.
		return "", nil
	}

	// The files of the agent are diagnostics, not the result of the task:
	// they stay out of the commit. A pathspec exclude of an ignored file
	// makes git add fail, so the diagnostics are staged with everything and
	// then removed from the index.
	stage := exec.CommandContext(ctx, "git", "add", "-A", "--", ".")
	stage.Dir = workspace
	if output, err := stage.CombinedOutput(); err != nil {
		return "", fmt.Errorf("runner: git add failed: %w: %s",
			err, strings.TrimSpace(string(output)))
	}
	excluded := append([]string{"agent.log", "report.md", "task.json"}, excludes...)
	diagnostics := exec.CommandContext(ctx, "git", append([]string{"ls-files", "--cached", "--"}, excluded...)...)
	diagnostics.Dir = workspace
	staged, err := diagnostics.Output()
	if err != nil {
		return "", fmt.Errorf("runner: git ls-files failed: %w", err)
	}
	paths := strings.Fields(string(staged))
	if len(paths) > 0 {
		reset := exec.CommandContext(ctx, "git", append([]string{"reset", "-q", "--"}, paths...)...)
		reset.Dir = workspace
		if output, err := reset.CombinedOutput(); err != nil {
			return "", fmt.Errorf("runner: git reset failed: %w: %s",
				err, strings.TrimSpace(string(output)))
		}
	}
	commit := []string{"-c", "user.name=taskmesh-runner", "-c", "user.email=runner@taskmesh",
		"commit"}
	if allowEmpty {
		commit = append(commit, "--allow-empty")
	}
	commit = append(commit, "-m", "taskmesh: "+claim.Task.Title)

	commands := [][]string{
		append([]string{"git"}, commit...),
		{"git", "rev-parse", "HEAD"},
	}
	for _, arguments := range commands {
		command := exec.CommandContext(ctx, arguments[0], arguments[1:]...)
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

// runGit runs a git command in the workspace and returns its error.
func runGit(ctx context.Context, workspace string, arguments ...string) error {
	command := exec.CommandContext(ctx, "git", arguments...)
	command.Dir = workspace
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("runner: git %s failed: %w: %s",
			strings.Join(arguments, " "), err, strings.TrimSpace(string(output)))
	}
	return nil
}

// publish pushes the commit of the workspace to the result ref.
//
// A run without a result remote has nothing to publish: the caller must not
// report a remote delivery (SPEC §26 GIT-001).
func (a *Agent) publish(ctx context.Context, workspace string, claim claimResult,
	head string) error {
	remote := a.cfg.PublishRemote
	if remote == "" {
		remote = claim.Handoff.ResultRemote
	}
	if remote == "" {
		return errNoDelivery
	}

	// A shallow clone cannot be pushed: the remote refuses the update
	// ("shallow update not allowed"). The history of the workspace is
	// fetched before the publication, so the result carries the base commit
	// the server verifies.
	if err := unshallowWorkspace(ctx, workspace); err != nil {
		return err
	}

	command := exec.CommandContext(ctx, "git", "push", remote, head+":"+claim.Handoff.ResultRef)
	command.Dir = workspace
	// The push spawns git-remote-https: the child dies with the context, but
	// the helper may hold the pipe. The delay closes the pipe, so the
	// publication keeps its budget.
	command.WaitDelay = publicationWaitDelay
	if output, err := command.CombinedOutput(); err != nil {
		return fmt.Errorf("runner: the publication failed: %w: %s",
			err, strings.TrimSpace(string(output)))
	}
	return nil
}

// unshallowWorkspace fetches the full history of a shallow workspace.
//
// The remote of the workspace is the source of the task, so the history is
// available locally and the fetch needs the source remote, not the result
// remote (SPEC §26 GIT-011).
func unshallowWorkspace(ctx context.Context, workspace string) error {
	command := exec.CommandContext(ctx, "git", "rev-parse", "--is-shallow-repository")
	command.Dir = workspace
	output, err := command.CombinedOutput()
	if err != nil {
		return fmt.Errorf("runner: read the depth of the workspace: %w: %s",
			err, strings.TrimSpace(string(output)))
	}
	if strings.TrimSpace(string(output)) != "true" {
		return nil
	}

	fetch := exec.CommandContext(ctx, "git", "fetch", "--unshallow", "origin")
	fetch.Dir = workspace
	// The network fetch spawns a remote helper that may hold the pipe.
	fetch.WaitDelay = publicationWaitDelay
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
