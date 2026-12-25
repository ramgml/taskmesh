// Package runner implements the managed runner of TaskMesh.
//
// The runner is a thin, dependency free client of the public REST API: it
// claims a managed task, executes it in an isolated workspace, keeps the
// lease alive with an independent heartbeat and reports the result.
//
// The server stays the only source of truth for ownership: the runner never
// writes to the database and never changes the state of a task by itself.
package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config is the configuration of a runner.
type Config struct {
	// ServerURL is the base URL of the TaskMesh API.
	ServerURL string `json:"server_url"`
	// Token is the bearer token of the runner identity.
	Token string `json:"token"`
	// WorkspaceRoot is the directory that holds the workspaces.
	WorkspaceRoot string `json:"workspace_root"`
	// Executor is the command that performs the work of a task.
	Executor string `json:"executor"`
	// ExecutorArgs are the arguments of the executor.
	ExecutorArgs []string `json:"executor_args"`
	// Isolation is the sandbox of a run: "bubblewrap" or "none".
	Isolation string `json:"isolation"`
	// HeartbeatInterval is the period of the heartbeat.
	HeartbeatInterval Duration `json:"heartbeat_interval"`
	// LeaseSeconds is the lease duration of a run.
	LeaseSeconds int `json:"lease_seconds"`
	// PollInterval is the pause between two claims.
	PollInterval Duration `json:"poll_interval"`
	// ClaimCapabilities are the capabilities this runner holds and asks the
	// server to match against the task.
	//
	// They narrow which tasks the runner may claim: a task that requires a
	// capability outside this list does not match. The server still checks
	// them against the identity, so a runner cannot claim a role it does
	// not hold.
	ClaimCapabilities []string `json:"claim_capabilities"`
	// Timeout bounds the execution of a single task.
	Timeout Duration `json:"timeout"`
	// ReportTimeout bounds the report of the outcome of a task. The report
	// outlives the deadline of the run: a task that runs out of time still
	// has to be reported, otherwise the server keeps the run in the active
	// state until the lease expires and the work is lost.
	ReportTimeout Duration `json:"report_timeout"`
	// IdleBackoffMax is the largest pause between two claims of an empty
	// queue. The runner starts with the poll interval and doubles the pause
	// while the queue stays empty: an idle worker does not spend the
	// server with requests that cannot bring a task.
	IdleBackoffMax Duration `json:"idle_backoff_max"`
	// PublishRemote is the remote the result is published to. When it is
	// empty the runner only commits locally.
	PublishRemote string `json:"publish_remote"`
	// SandboxMountRoot is the directory of the host that holds the mount
	// points of the sandbox. The root of the sandbox is read only, so the
	// mount point has to exist before the sandbox starts: the runner
	// creates it and removes it after the run.
	SandboxMountRoot string `json:"sandbox_mount_root"`
	// SandboxHome is the home directory inside the sandbox. It is empty by
	// default: the sandbox uses the workspace as the home. An executor that
	// needs its own configuration, for example a coding agent with a
	// credential file, needs the real home of the user.
	SandboxHome string `json:"sandbox_home"`
	// SandboxShareNetwork keeps the network namespace of the host. An
	// executor that talks to a service, for example a model API, needs it.
	SandboxShareNetwork bool `json:"sandbox_share_network"`
	// SandboxWritableMounts are the paths that the sandbox mounts with write
	// access. The root of the sandbox is read only, so an executor cannot
	// write outside of the workspace without an explicit mount.
	SandboxWritableMounts []string `json:"sandbox_writable_mounts"`
	// ExecutorEnv holds the environment of the executor. It is the way to
	// pass the settings of an agent, for example the provider and the model.
	ExecutorEnv map[string]string `json:"executor_env"`
	// Debug enables the verbose log.
	Debug bool `json:"debug"`
}

// DefaultConfig returns the configuration used when the file omits a value.
func DefaultConfig() Config {
	return Config{
		ServerURL:         "http://127.0.0.1:8090",
		WorkspaceRoot:     "/var/lib/taskmesh/workspaces",
		Executor:          "",
		Isolation:         "bubblewrap",
		SandboxMountRoot:  "/taskmesh-workspace",
		HeartbeatInterval: Duration{30 * time.Second},
		LeaseSeconds:      300,
		PollInterval:      Duration{5 * time.Second},
		Timeout:           Duration{30 * time.Minute},
		ReportTimeout:     Duration{2 * time.Minute},
		IdleBackoffMax:    Duration{60 * time.Second},
	}
}

// LoadConfig reads the configuration of the runner.
//
// The values of the environment override the values of the file, so the token
// never has to be written into the configuration file.
func LoadConfig(path string) (Config, error) {
	cfg := DefaultConfig()

	if path != "" {
		raw, err := os.ReadFile(path)
		if err != nil {
			return Config{}, fmt.Errorf("runner: read the configuration: %w", err)
		}
		if err := json.Unmarshal(raw, &cfg); err != nil {
			return Config{}, fmt.Errorf("runner: parse the configuration: %w", err)
		}
	}

	if value := os.Getenv("TASKMESH_SERVER_URL"); value != "" {
		cfg.ServerURL = value
	}
	if value := os.Getenv("TASKMESH_RUNNER_TOKEN"); value != "" {
		cfg.Token = value
	}
	if value := os.Getenv("TASKMESH_RUNNER_WORKSPACES"); value != "" {
		cfg.WorkspaceRoot = value
	}
	if value := os.Getenv("TASKMESH_RUNNER_EXECUTOR"); value != "" {
		cfg.Executor = value
	}
	if value := os.Getenv("TASKMESH_RUNNER_ISOLATION"); value != "" {
		cfg.Isolation = value
	}

	cfg.ServerURL = strings.TrimRight(cfg.ServerURL, "/")
	if cfg.ServerURL == "" {
		return Config{}, errors.New("runner: the server URL must not be empty")
	}
	if cfg.Token == "" {
		return Config{}, errors.New("runner: the token must not be empty")
	}
	if cfg.Executor == "" {
		return Config{}, errors.New("runner: the executor command must not be empty")
	}
	if cfg.HeartbeatInterval.Duration <= 0 {
		cfg.HeartbeatInterval = Duration{30 * time.Second}
	}
	if cfg.PollInterval.Duration <= 0 {
		cfg.PollInterval = Duration{5 * time.Second}
	}
	if cfg.LeaseSeconds <= 0 {
		cfg.LeaseSeconds = 300
	}
	if cfg.Timeout.Duration <= 0 {
		cfg.Timeout = Duration{30 * time.Minute}
	}
	if cfg.ReportTimeout.Duration <= 0 {
		cfg.ReportTimeout = Duration{2 * time.Minute}
	}
	if cfg.ReportTimeout.Duration >= cfg.Timeout.Duration {
		return Config{}, errors.New(
			"runner: the report timeout must be shorter than the timeout of a task")
	}
	if cfg.WorkspaceRoot == "" {
		cfg.WorkspaceRoot = "/var/lib/taskmesh/workspaces"
	}
	// Claim capabilities are optional; a runner without them keeps the old
	// behaviour (claim any managed task its identity may take).
	for _, capability := range cfg.ClaimCapabilities {
		if strings.TrimSpace(capability) == "" {
			return Config{}, errors.New("runner: claim_capabilities must not contain empty values")
		}
	}
	return cfg, nil
}

// Duration is a duration that reads a human readable string from the
// configuration file, for example "30s".
type Duration struct {
	// Duration is the parsed duration.
	time.Duration
}

// UnmarshalJSON reads a duration from a string or from a number of
// nanoseconds.
func (d *Duration) UnmarshalJSON(raw []byte) error {
	text := strings.Trim(string(raw), `"`)
	if text == "" || text == "null" {
		d.Duration = 0
		return nil
	}
	if parsed, err := time.ParseDuration(text); err == nil {
		d.Duration = parsed
		return nil
	}
	nanoseconds, err := strconv.ParseInt(text, 10, 64)
	if err != nil {
		return fmt.Errorf("runner: the duration %q is invalid", text)
	}
	d.Duration = time.Duration(nanoseconds)
	return nil
}

// MarshalJSON writes the duration as a string.
func (d Duration) MarshalJSON() ([]byte, error) {
	return []byte(`"` + d.Duration.String() + `"`), nil
}

// client is the HTTP client of the runner.
type client struct {
	baseURL string
	token   string
	http    *http.Client
}

// newClient creates the HTTP client of the runner.
func newClient(cfg Config) *client {
	return &client{
		baseURL: cfg.ServerURL,
		token:   cfg.Token,
		http:    &http.Client{Timeout: 60 * time.Second},
	}
}

// taskStatus reads the status of a task.
func (c *client) taskStatus(ctx context.Context, taskID string) (string, error) {
	var answer struct {
		Task struct {
			Status string `json:"status"`
		} `json:"task"`
	}
	if _, err := c.do(ctx, "GET", "/v1/tasks/"+taskID, nil, &answer); err != nil {
		return "", err
	}
	return answer.Task.Status, nil
}

// httpError is an answer of the server with a status code. The status tells
// the caller what kind of failure it is: a closed run answers with 409.
type httpError struct {
	// status is the code of the answer.
	status int
	// message is the description of the failure.
	message string
}

// Error returns the description of the failure.
func (e *httpError) Error() string { return e.message }

// Status returns the code of the answer.
func (e *httpError) Status() int { return e.status }

// do performs a request and decodes the answer.
func (c *client) do(ctx context.Context, method, path string, body any,
	out any) (int, error) {

	var reader io.Reader
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("runner: encode the request: %w", err)
		}
		reader = bytes.NewReader(encoded)
	}

	request, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, reader)
	if err != nil {
		return 0, fmt.Errorf("runner: build the request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}

	response, err := c.http.Do(request)
	if err != nil {
		return 0, fmt.Errorf("runner: send the request: %w", err)
	}
	defer func() { _ = response.Body.Close() }()

	raw, err := io.ReadAll(response.Body)
	if err != nil {
		return response.StatusCode, fmt.Errorf("runner: read the answer: %w", err)
	}

	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return response.StatusCode, fmt.Errorf("runner: decode the answer: %w", err)
		}
	}
	return response.StatusCode, nil
}

// errorResponse is the body of a failed command.
type errorResponse struct {
	// Code is the stable error code.
	Code string `json:"code"`
	// Message explains the failure.
	Message string `json:"message"`
}

// claimResult is the answer of a claim.
type claimResult struct {
	// Claimed reports whether a run was allocated.
	Claimed bool `json:"claimed"`
	// Reason is the machine readable reason of an empty claim.
	Reason string `json:"reason"`
	// Task is the claimed task.
	Task taskPayload `json:"task"`
	// Run is the allocated run.
	Run runPayload `json:"run"`
	// Handoff is the Git snapshot of the run.
	Handoff *handoffPayload `json:"handoff"`
}

// taskPayload is the task of a claim.
type taskPayload struct {
	ID       string `json:"id"`
	Title    string `json:"title"`
	Revision int64  `json:"revision"`
	// ContentRevision is the content identity of the claimed task.
	ContentRevision int64 `json:"content_revision"`
	// Instructions describe the work of the task.
	Instructions string `json:"instructions,omitempty"`
	// AcceptanceCriteria are the criteria of the accepted result.
	AcceptanceCriteria []string `json:"acceptance_criteria,omitempty"`
}

// runPayload is the run of a claim.
type runPayload struct {
	ID             string `json:"id"`
	FencingToken   int64  `json:"fencing_token"`
	LeaseExpiresAt string `json:"lease_expires_at"`
}

// handoffPayload is the Git snapshot of a run.
type handoffPayload struct {
	GitProfileID string `json:"git_profile_id"`
	SourceRemote string `json:"source_remote"`
	ResultRemote string `json:"result_remote"`
	TargetBranch string `json:"target_branch"`
	ResultRef    string `json:"result_ref"`
	BaseCommit   string `json:"base_commit"`
	Delivery     string `json:"delivery"`
}

// claimNext asks the server for the next managed task.
func (c *client) claimNext(ctx context.Context, requestKey string,
	policies []string, capabilities []string) (claimResult, error) {

	body := map[string]any{
		"request_key":        requestKey,
		"execution_policies": policies,
	}
	if len(capabilities) > 0 {
		body["required_capabilities"] = capabilities
	}

	var result claimResult
	status, err := c.do(ctx, http.MethodPost, "/v1/claims", body, &result)
	if err != nil {
		return result, err
	}
	if status == http.StatusNoContent {
		return claimResult{Claimed: false}, nil
	}
	if status >= 400 {
		return result, fmt.Errorf("runner: the claim failed with status %d", status)
	}
	return result, nil
}

// heartbeat extends the lease of the run.
func (c *client) heartbeat(ctx context.Context, runID string, fencingToken int64,
	leaseSeconds int) error {

	body := map[string]any{"fencing_token": fencingToken}
	if leaseSeconds > 0 {
		body["lease_seconds"] = leaseSeconds
	}
	status, err := c.do(ctx, http.MethodPost, "/v1/runs/"+runID+"/heartbeat", body, nil)
	if err != nil {
		return err
	}
	if status >= 400 {
		return &httpError{status: status, message: fmt.Sprintf(
			"runner: the heartbeat failed with status %d", status)}
	}
	return nil
}

// progress writes a progress event of the run.
func (c *client) progress(ctx context.Context, runID string, fencingToken int64,
	clientEventID, message string) error {

	body := map[string]any{
		"fencing_token":   fencingToken,
		"client_event_id": clientEventID,
		"message":         message,
	}
	status, err := c.do(ctx, http.MethodPost, "/v1/runs/"+runID+"/events", body, nil)
	if err != nil {
		return err
	}
	if status >= 400 {
		return fmt.Errorf("runner: the progress event failed with status %d", status)
	}
	return nil
}

// complete reports the successful result of the run.
func (c *client) complete(ctx context.Context, runID string, fencingToken int64,
	result map[string]any) error {

	body := map[string]any{
		"fencing_token": fencingToken,
		"result":        result,
	}
	status, err := c.do(ctx, http.MethodPost, "/v1/runs/"+runID+"/complete", body, nil)
	if err != nil {
		return err
	}
	if status >= 400 {
		return fmt.Errorf("runner: the completion failed with status %d", status)
	}
	return nil
}

// fail reports the failed result of the run.
//
// The salvaged Git work of the attempt, if any, travels with the report: the
// code of a failed run stays reachable through the result ref of the run
// (SPEC §26 GIT-011).
func (c *client) fail(ctx context.Context, runID string, fencingToken int64,
	code, message string, retryable bool, salvaged *salvagedResult) error {

	body := map[string]any{
		"fencing_token": fencingToken,
		// A retry of the failure report is idempotent: the key is derived
		// from the run, so the same report is replayed and does not fail the
		// run twice (SPEC §19 IDEM-002).
		"request_key": "fail-" + runID,
		"error": map[string]any{
			"code": code, "message": message, "retryable": retryable,
		},
	}
	if salvaged != nil {
		body["salvaged"] = salvaged
	}
	status, err := c.do(ctx, http.MethodPost, "/v1/runs/"+runID+"/fail", body, nil)
	if err != nil {
		return err
	}
	if status >= 400 {
		return fmt.Errorf("runner: the failure report failed with status %d", status)
	}
	return nil
}

// block asks the server for an intervention.
func (c *client) block(ctx context.Context, runID string, fencingToken int64,
	reason string) error {

	body := map[string]any{
		"fencing_token": fencingToken,
		"reason":        reason,
	}
	status, err := c.do(ctx, http.MethodPost, "/v1/runs/"+runID+"/block", body, nil)
	if err != nil {
		return err
	}
	if status >= 400 {
		return fmt.Errorf("runner: the block request failed with status %d", status)
	}
	return nil
}
