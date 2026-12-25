// commands.go implements the tasks namespace of proposal §2. Every handler
// builds exactly one documented REST request (api/openapi.yaml) and renders
// the server response unchanged. No handler branches on a harness, IDE or
// MCP capability.
package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"strings"
)

// runTasks dispatches the tasks namespace.
func (a *app) runTasks(ctx context.Context, opts globalOpts, args []string) *cliError {
	if len(args) == 0 {
		return usageError("invalid_flag",
			"a tasks command is required: list, get, create, claim, heartbeat, progress, "+
				"complete, fail, block, release, cancel, review, events, comments list/create")
	}
	if args[0] == "help" || args[0] == "--help" || args[0] == "-h" {
		printUsage(a.stdout)
		return nil
	}
	switch args[0] {
	case "list":
		return a.cmdTasksList(ctx, opts, args[1:])
	case "get":
		return a.cmdTasksGet(ctx, opts, args[1:])
	case "create":
		return a.cmdTasksCreate(ctx, opts, args[1:])
	case "claim":
		return a.cmdTasksClaim(ctx, opts, args[1:])
	case "heartbeat":
		return a.cmdRunHeartbeat(ctx, opts, args[1:])
	case "progress":
		return a.cmdRunProgress(ctx, opts, args[1:])
	case "complete":
		return a.cmdRunComplete(ctx, opts, args[1:])
	case "fail":
		return a.cmdRunFail(ctx, opts, args[1:])
	case "block":
		return a.cmdRunBlockRelease(ctx, opts, args[1:], "block")
	case "release":
		return a.cmdRunBlockRelease(ctx, opts, args[1:], "release")
	case "cancel":
		return a.cmdTaskCancel(ctx, opts, args[1:])
	case "review":
		return a.cmdTaskReview(ctx, opts, args[1:])
	case "events":
		return a.cmdTasksEvents(ctx, opts, args[1:])
	case "comments", "comment":
		return a.runTaskComments(ctx, opts, args[1:])
	default:
		return usageError("invalid_flag", "unknown tasks command %q", args[0])
	}
}

// requestKeySpec is the spec fragment shared by mutating commands.
func withRequestKey(specs map[string]flagKind) map[string]flagKind {
	specs["request-key"] = kindString
	return specs
}

// callJSON resolves the client, sends one request and renders the result.
func (a *app) callJSON(ctx context.Context, opts globalOpts, method, path string,
	query url.Values, body any, requestKey string) *cliError {
	client, cerr := a.restClientFor(opts)
	if cerr != nil {
		return cerr
	}
	raw, status, cerr := client.doJSON(ctx, method, path, query, body, requestKey, false)
	_ = status
	if cerr != nil {
		return cerr
	}
	a.renderSuccess(raw)
	return nil
}

func validateLimit(name string, v int, present bool) *cliError {
	if present && (v < 1 || v > 500) {
		return usageError("invalid_flag", "--%s must be between 1 and 500, got %d", name, v)
	}
	return nil
}

// --- tasks list / get / events -------------------------------------------

func (a *app) cmdTasksList(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, map[string]flagKind{
		"status": kindList, "parent-task-id": kindString, "only-subtasks": kindBool,
		"limit": kindInt, "cursor": kindString,
	})
	if cerr != nil {
		return cerr
	}
	if cerr := fv.noPositional(); cerr != nil {
		return cerr
	}
	limit, limitSet, cerr := fv.intValue("limit")
	if cerr != nil {
		return cerr
	}
	if cerr := validateLimit("limit", limit, limitSet); cerr != nil {
		return cerr
	}
	q := url.Values{}
	if statuses := fv.list("status", true); len(statuses) > 0 {
		// The server reads a single status parameter and split it on
		// commas (listTasks/stringSlice), so repeat parameters would be
		// silently dropped; send one comma-joined value.
		q.Set("status", strings.Join(statuses, ","))
	}
	if fv.has("parent-task-id") {
		q.Set("parent_task_id", fv.str("parent-task-id"))
	}
	if fv.boolean("only-subtasks") {
		q.Set("only_subtasks", "true")
	}
	if limitSet {
		q.Set("limit", fmt.Sprint(limit))
	}
	if fv.has("cursor") {
		q.Set("cursor", fv.str("cursor"))
	}
	return a.callJSON(ctx, opts, http.MethodGet, "/tasks", q, nil, "")
}

func (a *app) cmdTasksGet(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, map[string]flagKind{"reviews-limit": kindInt})
	if cerr != nil {
		return cerr
	}
	id, cerr := fv.onePositional("TASK_ID")
	if cerr != nil {
		return cerr
	}
	limit, limitSet, cerr := fv.intValue("reviews-limit")
	if cerr != nil {
		return cerr
	}
	if cerr := validateLimit("reviews-limit", limit, limitSet); cerr != nil {
		return cerr
	}
	q := url.Values{}
	if limitSet {
		q.Set("reviews_limit", fmt.Sprint(limit))
	}
	return a.callJSON(ctx, opts, http.MethodGet, "/tasks/"+url.PathEscape(id), q, nil, "")
}

func (a *app) cmdTasksEvents(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, map[string]flagKind{
		"after": kindInt64, "task-id": kindString, "run-id": kindString, "limit": kindInt,
	})
	if cerr != nil {
		return cerr
	}
	if cerr := fv.noPositional(); cerr != nil {
		return cerr
	}
	limit, limitSet, cerr := fv.intValue("limit")
	if cerr != nil {
		return cerr
	}
	if cerr := validateLimit("limit", limit, limitSet); cerr != nil {
		return cerr
	}
	q := url.Values{}
	if after, ok, cerr := fv.int64Value("after"); cerr != nil {
		return cerr
	} else if ok {
		q.Set("after", fmt.Sprint(after))
	}
	if fv.has("task-id") {
		q.Set("task_id", fv.str("task-id"))
	}
	if fv.has("run-id") {
		q.Set("run_id", fv.str("run-id"))
	}
	if limitSet {
		q.Set("limit", fmt.Sprint(limit))
	}
	// No --follow in the MVP (coordinator decision 7): reads are cursor
	// polling through next_cursor/--after only.
	return a.callJSON(ctx, opts, http.MethodGet, "/events", q, nil, "")
}

// --- tasks create ----------------------------------------------------------

func (a *app) cmdTasksCreate(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"title": kindString, "instructions": kindString,
		"acceptance-criterion": kindList,
		"depends-on":           kindList,
		"priority":             kindInt,
		"required-capability":  kindList,
		"execution-policy":     kindString,
		"review-policy":        kindString,
		"workspace-mode":       kindString,
		"exclusive-resource":   kindList,
		"max-attempts":         kindInt,
		"lease-seconds":        kindInt,
		"available-at":         kindString,
		"context-file":         kindString,
		"git-profile-id":       kindString,
		"base-commit":          kindString,
		"assignment-policy":    kindString,
		"preferred-agent-id":   kindString,
		"preferred-until":      kindString,
	}))
	if cerr != nil {
		return cerr
	}
	if cerr := fv.noPositional(); cerr != nil {
		return cerr
	}
	title, cerr := fv.requiredString("title")
	if cerr != nil {
		return cerr
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{"title": title, "request_key": key}
	setStr := func(flag, field string) {
		if fv.has(flag) {
			body[field] = fv.str(flag)
		}
	}
	setStr("instructions", "instructions")
	setStr("execution-policy", "execution_policy")
	setStr("review-policy", "review_policy")
	setStr("workspace-mode", "workspace_mode")
	setStr("available-at", "available_at")
	setStr("git-profile-id", "git_profile_id")
	setStr("base-commit", "base_commit")
	setStr("assignment-policy", "assignment_policy")
	setStr("preferred-agent-id", "preferred_agent_id")
	setStr("preferred-until", "preferred_until")
	// Acceptance criteria are free text: repeated flags, no comma split.
	if criteria := fv.list("acceptance-criterion", false); len(criteria) > 0 {
		body["acceptance_criteria"] = criteria
	}
	if deps := fv.list("depends-on", true); len(deps) > 0 {
		body["depends_on"] = deps
	}
	if caps := fv.list("required-capability", true); len(caps) > 0 {
		body["required_capabilities"] = caps
	}
	if resources := fv.list("exclusive-resource", true); len(resources) > 0 {
		body["exclusive_resources"] = resources
	}
	for _, name := range []struct{ flag, field string }{
		{"priority", "priority"}, {"max-attempts", "max_attempts"}, {"lease-seconds", "lease_seconds"},
	} {
		if v, ok, cerr := fv.intValue(name.flag); cerr != nil {
			return cerr
		} else if ok {
			body[name.field] = v
		}
	}
	if fv.has("context-file") {
		raw, cerr := loadJSONFile(fv.str("context-file"), "--context-file", "object")
		if cerr != nil {
			return cerr
		}
		body["context"] = raw
	}
	return a.callJSON(ctx, opts, http.MethodPost, "/tasks", nil, body, key)
}

// --- tasks claim -----------------------------------------------------------

func (a *app) cmdTasksClaim(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"task-id": kindString, "host-id": kindString, "workspace-id": kindString,
		"client-instance-id": kindString, "required-capability": kindList,
		"execution-policy": kindList,
	}))
	if cerr != nil {
		return cerr
	}
	if cerr := fv.noPositional(); cerr != nil {
		return cerr
	}
	hostSet, wsSet := fv.has("host-id"), fv.has("workspace-id")
	if hostSet != wsSet {
		return usageError("invalid_flag", "--host-id and --workspace-id must be given together")
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{"request_key": key}
	if fv.has("task-id") {
		body["task_id"] = fv.str("task-id")
	}
	if hostSet {
		body["workspace"] = map[string]any{
			"host_id": fv.str("host-id"), "workspace_id": fv.str("workspace-id"),
		}
	}
	if fv.has("client-instance-id") {
		body["client_instance_id"] = fv.str("client-instance-id")
	}
	if caps := fv.list("required-capability", true); len(caps) > 0 {
		body["required_capabilities"] = caps
	}
	if policies := fv.list("execution-policy", true); len(policies) > 0 {
		body["execution_policies"] = policies
	}
	client, cerr := a.restClientFor(opts)
	if cerr != nil {
		return cerr
	}
	raw, _, cerr := client.doJSON(ctx, http.MethodPost, "/claims", nil, body, key, true)
	if cerr != nil {
		return cerr
	}
	// HTTP 204 is a normal outcome for polling loops: exit 0 with
	// claimed=false (proposal §5), rendered by renderSuccess for a nil raw.
	a.renderSuccess(raw)
	return nil
}

// --- run commands ----------------------------------------------------------

func fencingToken(fv *flagValues) (int64, *cliError) {
	if !fv.has("fencing-token") {
		return 0, usageError("invalid_flag", "--fencing-token is required")
	}
	v, _, cerr := fv.int64Value("fencing-token")
	return v, cerr
}

func leaseSeconds(fv *flagValues) (int, bool, *cliError) {
	v, ok, cerr := fv.intValue("lease-seconds")
	if cerr != nil {
		return 0, false, cerr
	}
	if ok && v < 1 {
		return 0, false, usageError("invalid_flag", "--lease-seconds must be at least 1, got %d", v)
	}
	return v, ok, nil
}

func (a *app) cmdRunHeartbeat(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"fencing-token": kindInt64, "lease-seconds": kindInt,
	}))
	if cerr != nil {
		return cerr
	}
	runID, cerr := fv.onePositional("RUN_ID")
	if cerr != nil {
		return cerr
	}
	token, cerr := fencingToken(fv)
	if cerr != nil {
		return cerr
	}
	lease, leaseSet, cerr := leaseSeconds(fv)
	if cerr != nil {
		return cerr
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{"fencing_token": token}
	if leaseSet {
		body["lease_seconds"] = lease
	}
	return a.callJSON(ctx, opts, http.MethodPost, "/runs/"+url.PathEscape(runID)+"/heartbeat", nil, body, key)
}

func (a *app) cmdRunProgress(ctx context.Context, opts globalOpts, args []string) *cliError {
	// No --request-key on purpose: this endpoint's contract uses
	// client_event_id as the event idempotency key and does not accept
	// X-Request-Key (proposal §2/§4). An explicit --request-key is an
	// unknown flag here.
	fv, cerr := parseCommandFlags(args, map[string]flagKind{
		"fencing-token": kindInt64, "client-event-id": kindString,
		"message": kindString, "data-file": kindString,
		"renew-lease": kindBool, "lease-seconds": kindInt,
	})
	if cerr != nil {
		return cerr
	}
	runID, cerr := fv.onePositional("RUN_ID")
	if cerr != nil {
		return cerr
	}
	token, cerr := fencingToken(fv)
	if cerr != nil {
		return cerr
	}
	eventID, cerr := fv.requiredString("client-event-id")
	if cerr != nil {
		return cerr
	}
	lease, leaseSet, cerr := leaseSeconds(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{"fencing_token": token, "client_event_id": eventID}
	if fv.has("message") {
		body["message"] = fv.str("message")
	}
	if fv.has("data-file") {
		raw, cerr := loadJSONFile(fv.str("data-file"), "--data-file", "object")
		if cerr != nil {
			return cerr
		}
		body["data"] = raw
	}
	if fv.boolean("renew-lease") {
		body["renew_lease"] = true
	}
	if leaseSet {
		body["lease_seconds"] = lease
	}
	return a.callJSON(ctx, opts, http.MethodPost, "/runs/"+url.PathEscape(runID)+"/events", nil, body, "")
}

func (a *app) cmdRunComplete(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"fencing-token": kindInt64, "outcome": kindString, "summary": kindString,
		"result-file": kindString,
	}))
	if cerr != nil {
		return cerr
	}
	runID, cerr := fv.onePositional("RUN_ID")
	if cerr != nil {
		return cerr
	}
	token, cerr := fencingToken(fv)
	if cerr != nil {
		return cerr
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	// Result merging (proposal §2, coordinator decision 6): --result-file
	// carries the object result (checks/artifacts/git); --outcome/--summary
	// are convenience fields merged into it. A differing value for the
	// same field is a local usage error; an identical value is harmless.
	result := map[string]json.RawMessage{}
	if fv.has("result-file") {
		members, cerr := loadJSONObjectMap(fv.str("result-file"), "--result-file")
		if cerr != nil {
			return cerr
		}
		result = members
	}
	for _, field := range []string{"outcome", "summary"} {
		if !fv.has(field) {
			continue
		}
		value := fv.str(field)
		if existing, ok := result[field]; ok {
			var existingStr string
			if err := json.Unmarshal(existing, &existingStr); err != nil {
				return usageError("invalid_flag",
					"--%s conflicts with result-file field %q which is not a string", field, field)
			}
			if existingStr != value {
				return usageError("invalid_flag",
					"--%s %q conflicts with result-file %s %q", field, value, field, existingStr)
			}
			continue
		}
		encoded, _ := json.Marshal(value)
		result[field] = encoded
	}
	body := map[string]any{"fencing_token": token, "request_key": key}
	if len(result) > 0 {
		body["result"] = result
	}
	return a.callJSON(ctx, opts, http.MethodPost, "/runs/"+url.PathEscape(runID)+"/complete", nil, body, key)
}

func (a *app) cmdRunFail(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"fencing-token": kindInt64,
		"error-code":    kindString,
		"message":       kindString,
		"retryable":     kindBool,
		"salvaged-file": kindString,
	}))
	if cerr != nil {
		return cerr
	}
	runID, cerr := fv.onePositional("RUN_ID")
	if cerr != nil {
		return cerr
	}
	token, cerr := fencingToken(fv)
	if cerr != nil {
		return cerr
	}
	code, cerr := fv.requiredString("error-code")
	if cerr != nil {
		return cerr
	}
	message, cerr := fv.requiredString("message")
	if cerr != nil {
		return cerr
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{
		"fencing_token": token,
		"error": map[string]any{
			"code": code, "message": message, "retryable": fv.boolean("retryable"),
		},
	}
	if fv.has("salvaged-file") {
		raw, cerr := loadJSONFile(fv.str("salvaged-file"), "--salvaged-file", "object")
		if cerr != nil {
			return cerr
		}
		body["salvaged"] = raw
	}
	return a.callJSON(ctx, opts, http.MethodPost, "/runs/"+url.PathEscape(runID)+"/fail", nil, body, key)
}

func (a *app) cmdRunBlockRelease(ctx context.Context, opts globalOpts, args []string, action string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"fencing-token": kindInt64, "reason": kindString,
	}))
	if cerr != nil {
		return cerr
	}
	runID, cerr := fv.onePositional("RUN_ID")
	if cerr != nil {
		return cerr
	}
	token, cerr := fencingToken(fv)
	if cerr != nil {
		return cerr
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{"fencing_token": token}
	if fv.has("reason") {
		body["reason"] = fv.str("reason")
	}
	return a.callJSON(ctx, opts, http.MethodPost,
		"/runs/"+url.PathEscape(runID)+"/"+action, nil, body, key)
}

// --- task cancel / review --------------------------------------------------

func (a *app) cmdTaskCancel(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{"reason": kindString}))
	if cerr != nil {
		return cerr
	}
	id, cerr := fv.onePositional("TASK_ID")
	if cerr != nil {
		return cerr
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{}
	if fv.has("reason") {
		body["reason"] = fv.str("reason")
	}
	return a.callJSON(ctx, opts, http.MethodPost, "/tasks/"+url.PathEscape(id)+"/cancel", nil, body, key)
}

func (a *app) cmdTaskReview(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"run-id": kindString, "task-revision": kindInt64, "decision": kindString,
		"summary": kindString, "findings-file": kindString,
		"resolved-finding-id": kindList,
	}))
	if cerr != nil {
		return cerr
	}
	id, cerr := fv.onePositional("TASK_ID")
	if cerr != nil {
		return cerr
	}
	runID, cerr := fv.requiredString("run-id")
	if cerr != nil {
		return cerr
	}
	decision, cerr := fv.requiredString("decision")
	if cerr != nil {
		return cerr
	}
	if decision != "approved" && decision != "changes_requested" {
		return usageError("invalid_flag",
			"--decision must be approved or changes_requested, got %q", decision)
	}
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{"run_id": runID, "decision": decision, "request_key": key}
	if rev, ok, cerr := fv.int64Value("task-revision"); cerr != nil {
		return cerr
	} else if ok {
		body["task_revision"] = rev
	}
	if fv.has("summary") {
		body["summary"] = fv.str("summary")
	}
	if fv.has("findings-file") {
		raw, cerr := loadJSONFile(fv.str("findings-file"), "--findings-file", "array")
		if cerr != nil {
			return cerr
		}
		body["findings"] = raw
	}
	if resolved := fv.list("resolved-finding-id", true); len(resolved) > 0 {
		body["resolved_finding_ids"] = resolved
	}
	return a.callJSON(ctx, opts, http.MethodPost, "/tasks/"+url.PathEscape(id)+"/review", nil, body, key)
}

// --- task comments ---------------------------------------------------------
//
// The comments endpoints (POST/GET /v1/tasks/{id}/comments, scope
// tasks:comment) are ordinary REST lifecycle operations: the server checks
// the scope and derives the author from the authenticated principal, so
// the CLI never sends author_id/id/created_at (the server decoder rejects
// unknown fields). Both the plural (comments) and singular (comment)
// spellings are accepted for the sub-namespace.

func (a *app) runTaskComments(ctx context.Context, opts globalOpts, args []string) *cliError {
	if len(args) == 0 {
		return usageError("invalid_flag", "a comments command is required: list or create")
	}
	switch args[0] {
	case "list":
		return a.cmdTaskCommentsList(ctx, opts, args[1:])
	case "create":
		return a.cmdTaskCommentCreate(ctx, opts, args[1:])
	default:
		return usageError("invalid_flag", "unknown comments command %q: expected list or create", args[0])
	}
}

func (a *app) cmdTaskCommentsList(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, map[string]flagKind{
		"cursor": kindString, "limit": kindInt,
	})
	if cerr != nil {
		return cerr
	}
	id, cerr := fv.onePositional("TASK_ID")
	if cerr != nil {
		return cerr
	}
	limit, limitSet, cerr := fv.intValue("limit")
	if cerr != nil {
		return cerr
	}
	if limitSet && (limit < 1 || limit > 100) {
		return usageError("invalid_flag", "--limit must be between 1 and 100, got %d", limit)
	}
	q := url.Values{}
	if fv.has("cursor") {
		q.Set("cursor", fv.str("cursor"))
	}
	if limitSet {
		q.Set("limit", fmt.Sprint(limit))
	}
	return a.callJSON(ctx, opts, http.MethodGet, "/tasks/"+url.PathEscape(id)+"/comments", q, nil, "")
}

func (a *app) cmdTaskCommentCreate(ctx context.Context, opts globalOpts, args []string) *cliError {
	fv, cerr := parseCommandFlags(args, withRequestKey(map[string]flagKind{
		"body": kindString, "run-id": kindString,
		"review-id": kindString, "finding-id": kindString,
	}))
	if cerr != nil {
		return cerr
	}
	id, cerr := fv.onePositional("TASK_ID")
	if cerr != nil {
		return cerr
	}
	// The server rejects a whitespace-only body and a body over 16 KiB;
	// the empty check is mirrored locally as a usage error, the size
	// limit stays a server domain error (payload_too_large, exit 5).
	bodyText, cerr := fv.requiredString("body")
	if cerr != nil {
		return cerr
	}
	if fv.has("finding-id") && !fv.has("review-id") {
		return usageError("invalid_flag", "--finding-id requires --review-id")
	}
	// The request key is mandatory for a comment create (CommentCreateRequest
	// in the OpenAPI contract): an explicit key wins, otherwise one is
	// generated for this invocation like every other mutating command. It
	// is sent both as X-Request-Key and as the documented body field; the
	// server prefers the header when both are present.
	key, cerr := a.resolveRequestKey(fv)
	if cerr != nil {
		return cerr
	}
	body := map[string]any{"body": bodyText, "request_key": key}
	if fv.has("run-id") {
		body["run_id"] = fv.str("run-id")
	}
	if fv.has("review-id") {
		body["review_id"] = fv.str("review-id")
	}
	if fv.has("finding-id") {
		body["finding_id"] = fv.str("finding-id")
	}
	return a.callJSON(ctx, opts, http.MethodPost, "/tasks/"+url.PathEscape(id)+"/comments", nil, body, key)
}
