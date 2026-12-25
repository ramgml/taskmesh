package runner

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

// Agent executes the managed tasks of the server.
type Agent struct {
	cfg    Config
	logger *slog.Logger
	client *client
}

// New creates a runner agent.
func New(cfg Config, logger *slog.Logger) *Agent {
	return &Agent{
		cfg:    cfg,
		logger: logger,
		client: newClient(cfg),
	}
}

// Run takes and executes tasks until the context is cancelled.
func (a *Agent) Run(ctx context.Context) error {
	a.logger.Info("taskmesh-runner started",
		slog.String("server_url", a.cfg.ServerURL),
		slog.String("workspace_root", a.cfg.WorkspaceRoot),
		slog.String("isolation", a.cfg.Isolation))

	// The pause between two claims grows while the queue stays empty: an
	// idle worker must not spend the server with requests that bring
	// nothing. The first claim after the pause is still fast enough.
	pause := a.cfg.PollInterval.Duration
	if pause <= 0 {
		pause = 5 * time.Second
	}
	maximum := a.cfg.IdleBackoffMax.Duration
	if maximum < pause {
		maximum = pause
	}

	for {
		if ctx.Err() != nil {
			return nil
		}
		executed, err := a.step(ctx)
		if err != nil {
			a.logger.Error("the task failed", slog.String("error", err.Error()))
		}
		if executed {
			pause = a.cfg.PollInterval.Duration
			if pause <= 0 {
				pause = 5 * time.Second
			}
			continue
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(pause):
		}
		if pause < maximum {
			pause *= 2
			if pause > maximum {
				pause = maximum
			}
			a.logger.Info("the queue is empty, the pause grows",
				slog.Duration("pause", pause))
		}
	}
}

// RunOnce executes a single task and returns.
func (a *Agent) RunOnce(ctx context.Context) error {
	executed, err := a.step(ctx)
	if err != nil {
		return err
	}
	if !executed {
		return fmt.Errorf("runner: no task was available")
	}
	return nil
}

// step takes one task and executes it.
//
// The report of the outcome tells the caller whether a task was executed: the
// empty queue is not an error.
func (a *Agent) step(ctx context.Context) (bool, error) {
	requestKey := fmt.Sprintf("runner-%d-%s", time.Now().UnixNano(), randomSuffix())

	claim, err := a.client.claimNext(ctx, requestKey, []string{"managed"}, a.cfg.ClaimCapabilities)
	if err != nil {
		return false, err
	}
	if !claim.Claimed {
		return false, nil
	}

	a.logger.Info("the task is claimed",
		slog.String("task_id", claim.Task.ID),
		slog.String("title", claim.Task.Title),
		slog.String("run_id", claim.Run.ID))

	if err := a.execute(ctx, claim); err != nil {
		return true, err
	}
	return true, nil
}

// execute performs the work of a claimed task.
func (a *Agent) execute(ctx context.Context, claim claimResult) error {
	runCtx, cancel := context.WithTimeout(ctx, a.cfg.Timeout.Duration)
	defer cancel()

	workspace, err := a.prepareWorkspace(claim.Run.ID)
	if err != nil {
		reportCtx, cancelReport := a.reportContext(ctx)
		defer cancelReport()
		return a.reportFailure(reportCtx, claim, err, nil)
	}

	// A task with a Git profile works on a clone of the source repository.
	if err := a.prepareRepository(workspace, claim); err != nil {
		reportCtx, cancelReport := a.reportContext(ctx)
		defer cancelReport()
		return a.reportFailure(reportCtx, claim, err, nil)
	}
	// The workspace of a failed task is kept for the diagnostics; the
	// workspace of a finished task is removed.
	keepWorkspace := true
	defer func() {
		// The mount point of the sandbox belongs to the host: it is removed
		// with the workspace.
		_ = os.RemoveAll(a.mountPoint(claim.Run.ID))
		if keepWorkspace {
			a.logger.Info("the workspace is kept",
				slog.String("path", workspace))
			return
		}
		_ = os.RemoveAll(workspace)
	}()

	// The heartbeat keeps the lease alive while the task runs.
	var heartbeatDone chan struct{}
	var heartbeatErr error
	var heartbeatMutex sync.Mutex
	heartbeatDone = make(chan struct{})
	go func() {
		defer close(heartbeatDone)
		ticker := time.NewTicker(a.cfg.HeartbeatInterval.Duration)
		defer ticker.Stop()
		for {
			select {
			case <-runCtx.Done():
				return
			case <-ticker.C:
				// The heartbeat has its own deadline: the deadline of the
				// run is the deadline of the work, and the lease of a run
				// that is still alive has to be kept until the work ends.
				beatCtx, cancelBeat := context.WithTimeout(context.WithoutCancel(ctx),
					a.cfg.ReportTimeout.Duration)
				err := a.client.heartbeat(beatCtx, claim.Run.ID, claim.Run.FencingToken,
					a.cfg.LeaseSeconds)
				cancelBeat()
				if err != nil {
					heartbeatMutex.Lock()
					heartbeatErr = err
					heartbeatMutex.Unlock()
					// A closed run rejects the heartbeat: the agent may
					// finish the run itself with the tools of the server.
					var failure *httpError
					if errors.As(err, &failure) && failure.Status() == http.StatusConflict {
						a.logger.Info("the run is closed",
							slog.String("run_id", claim.Run.ID))
					} else {
						a.logger.Error("the heartbeat failed",
							slog.String("run_id", claim.Run.ID),
							slog.String("error", err.Error()))
					}
					return
				}
			}
		}
	}()
	defer func() {
		cancel()
		<-heartbeatDone
	}()

	output, runErr := a.runExecutor(runCtx, workspace, claim)

	// The report of the outcome starts when the work is over. Its deadline
	// is its own: a task that ran out of time still has to tell the server
	// that it is over, otherwise the task returns to the queue forever
	// (SPEC §14 LEASE-009).
	reportCtx, cancelReport := a.reportContext(ctx)
	defer cancelReport()

	heartbeatMutex.Lock()
	heartbeatFailure := heartbeatErr
	heartbeatMutex.Unlock()
	if heartbeatFailure != nil {
		// The agent may close the run itself with the tools of the server.
		// The heartbeat of a closed run is rejected, and that is not a
		// failure of the task.
		if a.runIsFinished(reportCtx, claim) {
			a.logger.Info("the run was completed by the agent",
				slog.String("task_id", claim.Task.ID),
				slog.String("run_id", claim.Run.ID))
			return nil
		}
		// The failure of the executor is not lost: the report names both
		// reasons, and the work of the attempt is salvaged like on a plain
		// failure (SPEC §26 GIT-011).
		cause := heartbeatFailure
		if runErr != nil {
			cause = fmt.Errorf("%w; the executor also failed: %v",
				heartbeatFailure, runErr)
		}
		salvaged := a.salvageGit(reportCtx, claim, workspace)
		// The files of the task are stored before the report: the work of a
		// failed run is the result of the attempt.
		a.uploadArchive(reportCtx, claim, workspace)
		return a.reportFailure(reportCtx, claim, cause, salvaged)
	}
	if runErr != nil {
		// The work of a failed run is not lost: the files of the workspace
		// are stored as artifacts of the run, so the next attempt of the
		// task can build on them. A Git task also publishes its commit
		// under the result ref of the run: the archive holds no history,
		// and the next attempt would start from the base commit.
		salvaged := a.salvageGit(reportCtx, claim, workspace)
		a.uploadArchive(reportCtx, claim, workspace)
		return a.reportFailure(reportCtx, claim, runErr, salvaged)
	}

	// The files of the task are uploaded before the report: the workspace is
	// removed right after the completion, so the result of the work has to
	// be stored in the server first.
	// The result of the work is published to the git host first: the code
	// travels through the host, so the archive of the workspace is not a
	// second copy of the code.
	result, err := a.buildResult(reportCtx, workspace, claim, output)
	if err != nil {
		// The git host did not take the commit: the archive of the
		// workspace is the fallback of the delivery, so the result of the
		// work is not lost.
		a.uploadArchive(reportCtx, claim, workspace)
		return a.reportFailure(reportCtx, claim, err, nil)
	}

	// The files that are not a part of the commit are stored as artifacts:
	// the report of the agent and its log.
	a.uploadReports(reportCtx, claim, workspace)

	if err := a.client.complete(reportCtx, claim.Run.ID, claim.Run.FencingToken, result); err != nil {
		// The agent may complete the run itself with the MCP tools of the
		// server. The run is closed then, and the completion of the runner
		// has nothing left to do.
		if a.runIsFinished(reportCtx, claim) {
			a.logger.Info("the run was completed by the agent",
				slog.String("task_id", claim.Task.ID),
				slog.String("run_id", claim.Run.ID))
			return nil
		}
		return err
	}
	keepWorkspace = false
	a.logger.Info("the task is completed",
		slog.String("task_id", claim.Task.ID),
		slog.String("run_id", claim.Run.ID))
	return nil
}

// reportContext returns the context of the report of the outcome.
//
// The report lives on its own deadline, and the deadline starts when the
// report begins: the work of a task that runs out of time is still a result,
// and the server has to learn that the run is over.
func (a *Agent) reportContext(ctx context.Context) (context.Context, context.CancelFunc) {
	timeout := a.cfg.ReportTimeout.Duration
	if timeout <= 0 {
		timeout = 2 * time.Minute
	}
	return context.WithTimeout(context.WithoutCancel(ctx), timeout)
}

// uploadArchive stores the files of the task as an archive of the run.
//
// The archive is the fallback of the delivery: the code of the task travels
// through the git host, so the archive is packed only when the git host did
// not take the commit, or when the run failed and the work of the attempt
// has to stay available. A rejected upload does not fail the task: the
// answer of the executor stays the result of the run.
func (a *Agent) uploadArchive(ctx context.Context, claim claimResult, workspace string) {
	archive, err := workspaceArchive(workspace)
	if err != nil {
		a.logger.Error("the workspace is not packed",
			slog.String("run_id", claim.Run.ID),
			slog.String("error", err.Error()))
		return
	}
	artifact, err := a.client.uploadArtifact(ctx, claim.Run.ID,
		"workspace.tar.gz", "application/gzip", archive, claim.Run.FencingToken)
	if err != nil {
		if a.runIsFinished(ctx, claim) {
			a.logger.Info("the run is closed, the files are not uploaded",
				slog.String("run_id", claim.Run.ID))
			return
		}
		a.logger.Error("the workspace is not uploaded",
			slog.String("run_id", claim.Run.ID),
			slog.String("error", err.Error()))
		return
	}
	a.logger.Info("the workspace is uploaded",
		slog.String("run_id", claim.Run.ID),
		slog.String("artifact_id", artifact.ID),
		slog.Int64("size", artifact.Size))

}

// uploadReports stores the files of the result that are not a part of the
// commit: the report of the agent and its log.
//
// The commit of the result holds the code of the task. The report and the log
// describe the run, so they are stored as artifacts of the run.
func (a *Agent) uploadReports(ctx context.Context, claim claimResult, workspace string) {
	for _, file := range []struct {
		name      string
		mediaType string
	}{
		{name: "report.md", mediaType: "text/markdown"},
		{name: "agent.log", mediaType: "text/plain"},
	} {
		content, err := os.ReadFile(filepath.Join(workspace, file.name))
		if err != nil {
			// The file is optional: the run has no report or no log.
			continue
		}
		if _, err := a.client.uploadArtifact(ctx, claim.Run.ID,
			file.name, file.mediaType, content, claim.Run.FencingToken); err != nil {
			a.logger.Error("the file of the result is not uploaded",
				slog.String("run_id", claim.Run.ID),
				slog.String("name", file.name),
				slog.String("error", err.Error()))
		}
	}
}

// runIsFinished reports whether the run of the task is closed already: the
// agent completed it with the tools of the server.
func (a *Agent) runIsFinished(ctx context.Context, claim claimResult) bool {
	status, err := a.client.taskStatus(ctx, claim.Task.ID)
	if err != nil {
		return false
	}
	switch status {
	case "done", "review", "cancelled", "failed", "blocked":
		return true
	}
	return false
}

// reportFailure reports a failed run to the server.
//
// The report carries the salvaged Git work of the attempt, if the runner
// managed to publish it. The salvage is best effort: its failure never
// prevents the report (SPEC §26 GIT-011).
func (a *Agent) reportFailure(ctx context.Context, claim claimResult, cause error,
	salvaged *salvagedResult) error {

	message := cause.Error()
	if len(message) > 2000 {
		message = message[:2000]
	}
	if err := a.client.fail(ctx, claim.Run.ID, claim.Run.FencingToken,
		"runner_error", message, true, salvaged); err != nil {
		return err
	}
	return cause
}

// sandboxWorkspace is the mount point of the workspace inside the sandbox.
const sandboxWorkspace = "/taskmesh-workspace"

// executorOutput is the answer of the executor.
type executorOutput struct {
	// Outcome is the reported outcome of the work.
	Outcome string `json:"outcome"`
	// Summary explains the outcome.
	Summary string `json:"summary"`
	// Checks are the verification steps of the work.
	Checks []map[string]any `json:"checks"`
}

// runExecutor runs the executor of the task in the workspace.
//
// The process runs in its own process group, so the whole tree is stopped
// when the task is cancelled.
func (a *Agent) runExecutor(ctx context.Context, workspace string,
	claim claimResult) (executorOutput, error) {

	// The task is handed to the executor as a file and on the standard
	// input, so a simple shell script can read it.
	payload := map[string]any{
		"task_id":             claim.Task.ID,
		"title":               claim.Task.Title,
		"instructions":        claim.Task.Instructions,
		"acceptance_criteria": claim.Task.AcceptanceCriteria,
		"revision":            claim.Task.Revision,
		"content_revision":    claim.Task.ContentRevision,
		"run_id":              claim.Run.ID,
		"workspace":           workspace,
		// The runner owns the run: it publishes the result and closes the
		// run. The agent must not close it, or the result of the run is
		// lost.
		"close_run_by_runner": true,
	}
	if claim.Handoff != nil && claim.Handoff.ResultRef != "" {
		// The executor works in a clone of the source repository and its
		// result is published under the result ref of the run: the agent
		// needs both to commit and to describe its work.
		payload["git"] = map[string]any{
			"git_profile_id": claim.Handoff.GitProfileID,
			"source_remote":  claim.Handoff.SourceRemote,
			"result_remote":  claim.Handoff.ResultRemote,
			"target_branch":  claim.Handoff.TargetBranch,
			"result_ref":     claim.Handoff.ResultRef,
			"base_commit":    claim.Handoff.BaseCommit,
		}
	}
	encoded, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return executorOutput{}, fmt.Errorf("runner: encode the task: %w", err)
	}
	taskFile := filepath.Join(workspace, "task.json")
	if err := os.WriteFile(taskFile, encoded, 0o600); err != nil {
		return executorOutput{}, fmt.Errorf("runner: write the task file: %w", err)
	}

	command, err := a.command(ctx, workspace, claim)
	if err != nil {
		return executorOutput{}, fmt.Errorf("runner: build the command: %w", err)
	}
	command.Stdin = bytesReader(encoded)
	output, err := command.CombinedOutput()

	parsed := executorOutput{}
	if len(output) > 0 {
		if err := json.Unmarshal(trimJSON(output), &parsed); err != nil {
			parsed = executorOutput{
				Outcome: "success",
				Summary: strings.TrimSpace(string(output)),
			}
		}
	}
	if err != nil {
		return parsed, fmt.Errorf("runner: the executor failed: %w: %s",
			err, strings.TrimSpace(string(output)))
	}
	if parsed.Outcome == "" {
		parsed.Outcome = "success"
	}
	return parsed, nil
}

// mountPoint is the point of the host where the workspace of a run is
// mounted inside the sandbox.
func (a *Agent) mountPoint(runID string) string {
	root := a.cfg.SandboxMountRoot
	if root == "" {
		root = "/taskmesh-workspace"
	}
	return filepath.Join(root, runID)
}

// command builds the command of the executor with the sandbox.
func (a *Agent) command(ctx context.Context, workspace string,
	claim claimResult) (*exec.Cmd, error) {
	args := append([]string{}, a.cfg.ExecutorArgs...)

	var command *exec.Cmd
	if a.cfg.Isolation == "bubblewrap" {
		// The workspace is mounted at a point of the sandbox: a directory
		// cannot be mounted onto itself. The root of the sandbox is read
		// only, so the mount point has to exist before the sandbox starts.
		mountPoint := a.mountPoint(claim.Run.ID)
		if err := os.MkdirAll(mountPoint, 0o755); err != nil {
			return nil, fmt.Errorf("runner: create the mount point: %w", err)
		}
		sandbox := []string{
			"--unshare-all",
			"--die-with-parent",
			"--new-session",
			// The root of the host is mounted first, and the devices are
			// mounted after it: the other order hides the devices of the
			// sandbox under the read only tree of the host, and the agent
			// loses /dev/null.
			"--ro-bind", "/", "/",
			"--dev", "/dev",
			"--bind", workspace, mountPoint,
			"--chdir", mountPoint,
			"--setenv", "HOME", mountPoint,
			"--setenv", "TASKMESH_WORKSPACE", mountPoint,
			"--setenv", "TASKMESH_RUN_ID", filepath.Base(workspace),
		}
		if a.cfg.SandboxHome != "" {
			sandbox = append(sandbox, "--setenv", "HOME", a.cfg.SandboxHome)
		}
		for _, path := range a.cfg.SandboxWritableMounts {
			if _, err := os.Stat(path); err != nil {
				continue
			}
			sandbox = append(sandbox, "--bind", path, path)
		}
		// The executor is an agent with a shell tool: its temporary files
		// go to /tmp. A private tmpfs keeps /tmp writable without sharing
		// the host directory between runs, and it is mounted after the
		// read only root and the configured binds so that a configured
		// path cannot replace it.
		sandbox = append(sandbox, "--tmpfs", "/tmp")
		if a.cfg.PublishRemote != "" || a.cfg.SandboxShareNetwork {
			// The publication and the model API need the network, so the
			// network stays shared. Every other namespace stays isolated.
			sandbox = append(sandbox, "--share-net")
		}
		sandbox = append(sandbox, a.cfg.Executor)
		sandbox = append(sandbox, args...)
		command = exec.CommandContext(ctx, "bwrap", sandbox...)
		command.Env = a.executorEnv(workspace, claim)
	} else {
		// Without a sandbox the executor works in the workspace itself, so
		// the variable of the workspace points to a real directory.
		command = exec.CommandContext(ctx, a.cfg.Executor, args...)
		command.Dir = workspace
		command.Env = a.executorEnv(workspace, claim)
	}

	// The process group lets the runner stop the whole tree.
	command.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	command.Cancel = func() error {
		if command.Process == nil {
			return nil
		}
		// The negative pid addresses the whole process group.
		if err := syscall.Kill(-command.Process.Pid, syscall.SIGTERM); err != nil {
			return command.Process.Kill()
		}
		return nil
	}
	command.WaitDelay = 10 * time.Second
	return command, nil
}

// executorEnv builds the environment of the executor: the variables of the
// configuration, the workspace and the settings of the agent.
func (a *Agent) executorEnv(workspace string, claim claimResult) []string {
	env := os.Environ()
	env = append(env,
		"TASKMESH_WORKSPACE="+workspace,
		"TASKMESH_RUN_ID="+filepath.Base(workspace))
	// An agent that works inside the sandbox can reach the server of the
	// runner: the token of the runner identity is the token of the agent.
	// The configuration of the runner overrides the values.
	env = append(env,
		"TASKMESH_MCP_URL="+strings.TrimRight(a.cfg.ServerURL, "/")+"/mcp",
		"TASKMESH_MCP_TOKEN="+a.cfg.Token)
	if claim.Handoff != nil && claim.Handoff.ResultRef != "" {
		env = append(env,
			"TASKMESH_GIT_PROFILE_ID="+claim.Handoff.GitProfileID,
			"TASKMESH_GIT_SOURCE_REMOTE="+claim.Handoff.SourceRemote,
			"TASKMESH_GIT_RESULT_REMOTE="+claim.Handoff.ResultRemote,
			"TASKMESH_GIT_TARGET_BRANCH="+claim.Handoff.TargetBranch,
			"TASKMESH_GIT_RESULT_REF="+claim.Handoff.ResultRef,
			"TASKMESH_GIT_BASE_COMMIT="+claim.Handoff.BaseCommit)
	}
	names := make([]string, 0, len(a.cfg.ExecutorEnv))
	for name := range a.cfg.ExecutorEnv {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		env = append(env, name+"="+a.cfg.ExecutorEnv[name])
	}
	return env
}

// prepareWorkspace creates the isolated workspace of a run.
func (a *Agent) prepareWorkspace(runID string) (string, error) {
	workspace := filepath.Join(a.cfg.WorkspaceRoot, runID)
	if err := os.MkdirAll(workspace, 0o700); err != nil {
		return "", fmt.Errorf("runner: create the workspace: %w", err)
	}
	return workspace, nil
}
