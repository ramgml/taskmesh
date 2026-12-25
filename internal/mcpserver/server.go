// Package mcpserver implements the Remote MCP profile of TaskMesh.
//
// The MCP tools are thin adapters over the application services: the same
// model, the same state machine and the same errors as the REST profile
// (SPEC §21). A tool never starts a harness and never contains
// harness-specific logic.
package mcpserver

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/comments"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
)

// Dependencies are the services of the MCP profile.
type Dependencies struct {
	// Tasks is the task service.
	Tasks *tasks.Service
	// Claims is the claim service.
	Claims *claim.Service
	// Runs is the run service.
	Runs *runs.Service
	// Commands is the command service.
	Commands *commands.Service
	// Comments is the task comment service. It may be nil only in wiring
	// that predates comments; the comment tools then refuse with
	// internal_error instead of panicking.
	Comments *comments.Service
	// Artifacts is the artifact service.
	Artifacts *artifacts.Service
	// Auth authenticates the requests.
	Auth *auth.Authenticator
	// DisableLocalhostProtection turns off the DNS rebinding protection of
	// the transport. A published server behind a reverse proxy needs it:
	// the connection of the proxy is a loopback one, while the host name
	// of the client is a public one.
	DisableLocalhostProtection bool
	// Instructions are the harness-neutral agent instructions.
	Instructions string
	// Limits are the limits of the MCP transport.
	Limits Limits
	// RateLimiter bounds the request rate of an identity.
	RateLimiter *ratelimit.Limiter
}

// Limits are the limits of the MCP transport.
//
// The values come from the configuration of the deployment.
type Limits struct {
	// MaxRequestBytes bounds the body of a request.
	MaxRequestBytes int64
	// RateLimitPerMinute is the number of requests of an identity in one
	// minute. Zero disables the limit.
	RateLimitPerMinute int
	// RateBurst is the largest number of requests of an identity that are
	// accepted at once.
	RateBurst int
	// MaxArtifactBytes is the largest artifact of the MCP profile. Bigger
	// artifacts are transferred through the HTTP profile.
	MaxArtifactBytes int64
}

// Handler builds the Streamable HTTP handler of the MCP profile.
//
// The identity is resolved from the bearer token of the HTTP request, so the
// MCP profile uses exactly the same authorization as the REST profile.
func Handler(deps Dependencies) http.Handler {
	if deps.Limits.MaxArtifactBytes <= 0 {
		deps.Limits.MaxArtifactBytes = artifacts.MaxSmallArtifactBytes
	}
	var handler http.Handler = mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		principal, err := deps.Auth.Authenticate(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			// An unauthenticated request gets a server without tools: the
			// transport rejects the call before it reaches the domain.
			return newServer(deps, nil)
		}
		return newServer(deps, principal)
	}, &mcp.StreamableHTTPOptions{
		DisableLocalhostProtection: deps.DisableLocalhostProtection,
	})
	// The body of an MCP request is bounded by the same middleware as the
	// REST profile: an oversized request is rejected before it is decoded.
	if deps.Limits.MaxRequestBytes > 0 {
		handler = app.BodyLimitMiddleware(deps.Limits.MaxRequestBytes)(handler)
	}
	return handler
}

// newServer builds an MCP server for a single identity.
func newServer(deps Dependencies, principal *auth.Principal) *mcp.Server {
	server := mcp.NewServer(&mcp.Implementation{
		Name:    "taskmesh",
		Title:   "TaskMesh",
		Version: "1.0.0",
	}, nil)

	if principal == nil {
		return server
	}

	register(server, deps, principal)
	return server
}

// tool is the registration of a tool.
type tool struct {
	name        string
	description string
	handler     func(ctx context.Context, principal *auth.Principal,
		args map[string]any) (any, error)
}

// register adds the tools of the MCP profile.
func register(server *mcp.Server, deps Dependencies, principal *auth.Principal) {
	tools := []tool{
		{
			name:        "task_list",
			description: "List the tasks of the project with the scheduling diagnostics.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				filter := tasks.ListFilter{Limit: intArg(args, "limit")}
				for _, status := range stringArg(args, "status") {
					filter.Statuses = append(filter.Statuses, domain.TaskStatus(status))
				}
				if parent := textArg(args, "parent_task_id"); parent != "" {
					value := domain.TaskID(parent)
					filter.ParentTaskID = &value
				}
				if cursor := textArg(args, "cursor"); cursor != "" {
					parsed, err := postgres.ParseCursor(cursor)
					if err != nil {
						return nil, err
					}
					filter.Cursor = &parsed
				}
				list, next, err := deps.Tasks.List(ctx, principal, filter)
				if err != nil {
					return nil, err
				}
				return map[string]any{
					"tasks": list, "next_cursor": next.String(),
				}, nil
			},
		},
		{
			name:        "task_get",
			description: "Get a task with its dependencies, diagnostics and reviews.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				reviewsLimit := 0
				if raw, present := args["reviews_limit"]; present {
					switch value := raw.(type) {
					case float64:
						if value != float64(int64(value)) {
							return nil, domain.NewError(domain.CodeInvalidRequest,
								"reviews_limit must be an integer between 1 and %d", tasks.MaxReviewsLimit)
						}
						reviewsLimit = int(value)
					case int:
						reviewsLimit = value
					case int64:
						reviewsLimit = int(value)
					default:
						return nil, domain.NewError(domain.CodeInvalidRequest,
							"reviews_limit must be an integer between 1 and %d", tasks.MaxReviewsLimit)
					}
					if reviewsLimit < 1 || reviewsLimit > tasks.MaxReviewsLimit {
						return nil, domain.NewError(domain.CodeInvalidRequest,
							"reviews_limit must be an integer between 1 and %d", tasks.MaxReviewsLimit)
					}
				}
				commentsLimit, err := optionalIntArg(args, "comments_limit", 0, tasks.MaxCommentsLimit)
				if err != nil {
					return nil, err
				}
				detail, err := deps.Tasks.GetDetailWithOptions(ctx, principal, domain.TaskID(id), tasks.DetailOptions{
					ReviewsLimit:   reviewsLimit,
					CommentsLimit:  commentsLimit,
					CommentsCursor: textArg(args, "comments_cursor"),
				})
				if err != nil {
					return nil, err
				}
				task := detail.Task
				diagnostics, err := deps.Tasks.Diagnostics(ctx, principal, task.ID)
				if err != nil {
					return nil, err
				}
				dependencies, err := deps.Tasks.Dependencies(ctx, principal, task.ID)
				if err != nil {
					return nil, err
				}
				runs, err := deps.Runs.Runs(ctx, principal, task.ID)
				if err != nil {
					return nil, err
				}
				return map[string]any{
					"task": task, "diagnostics": diagnostics,
					"dependencies": dependencies, "runs": runs,
					"reviews": detail.Reviews, "last_review": detail.LastReview,
					"comments":             detail.Comments,
					"comments_next_cursor": detail.CommentsNextCursor,
				}, nil
			},
		},
		{
			name:        "task_create",
			description: "Create a task.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				request, err := createRequest(args)
				if err != nil {
					return nil, err
				}
				return deps.Tasks.Create(ctx, principal, request)
			},
		},
		{
			name:        "task_create_subtask",
			description: "Create a subtask of a task.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				parent, err := idArg(args, "parent_task_id")
				if err != nil {
					return nil, err
				}
				request, err := createRequest(args)
				if err != nil {
					return nil, err
				}
				return deps.Tasks.CreateSubtask(ctx, principal, domain.TaskID(parent), request)
			},
		},
		{
			name:        "task_update",
			description: "Update a task. expected_revision is the lifecycle version (the optimistic concurrency token); a content change also grows content_revision, a no-op or lifecycle-only update leaves it unchanged.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				revision := int64Arg(args, "expected_revision")
				if revision <= 0 {
					return nil, domain.NewError(domain.CodeInvalidRequest,
						"expected_revision is required")
				}
				request := tasks.UpdateRequest{
					TaskID:           domain.TaskID(id),
					ExpectedRevision: revision,
					RequestKey:       domain.RequestKey(textArg(args, "request_key")),
					Context:          mapArg(args, "context"),
				}
				if value := textArg(args, "title"); value != "" {
					request.Title = &value
				}
				if value := textArg(args, "instructions"); value != "" {
					request.Instructions = &value
				}
				if value := intArg(args, "priority"); value != 0 {
					request.Priority = &value
				}
				if value := intArg(args, "max_attempts"); value != 0 {
					request.MaxAttempts = &value
				}
				if list := stringArg(args, "acceptance_criteria"); list != nil {
					request.AcceptanceCriteria = list
				}
				if list := stringArg(args, "exclusive_resources"); list != nil {
					request.ExclusiveResources = list
				}
				if list := stringArg(args, "required_capabilities"); list != nil {
					request.RequiredCapabilities = capabilityArgs(args)
				}
				if value := textArg(args, "execution_policy"); value != "" {
					policy := domain.ExecutionPolicy(value)
					request.ExecutionPolicy = &policy
				}
				if value := textArg(args, "review_policy"); value != "" {
					policy := domain.ReviewPolicy(value)
					request.ReviewPolicy = &policy
				}
				if value := textArg(args, "workspace_mode"); value != "" {
					mode := domain.WorkspaceMode(value)
					request.WorkspaceMode = &mode
				}
				if value := textArg(args, "assignment_policy"); value != "" {
					policy := domain.AssignmentPolicy(value)
					request.AssignmentPolicy = &policy
				}
				if value := textArg(args, "git_profile_id"); value != "" {
					profile := domain.GitProfileID(value)
					request.GitProfileID = &profile
				}
				if value := textArg(args, "preferred_agent_id"); value != "" {
					agent := domain.AgentID(value)
					request.PreferredAgentID = &agent
				}
				if value := textArg(args, "base_commit"); value != "" {
					request.BaseCommit = &value
				}
				if value := manifestArg(args); value != nil {
					request.IntegrationManifest = value
				}
				return deps.Tasks.Update(ctx, principal, request)
			},
		},
		{
			name:        "task_claim",
			description: "Claim a task or the next suitable task of the project.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				// The request key is mandatory: a claim without a key
				// cannot be replayed safely after a lost answer.
				key := textArg(args, "request_key")
				if key == "" {
					return nil, domain.NewError(domain.CodeInvalidRequest,
						"request_key is required for a claim")
				}
				request := claim.Request{
					RequestKey:           domain.RequestKey(key),
					ClientInstanceID:     textArg(args, "client_instance_id"),
					RequiredCapabilities: capabilityArgs(args),
					ExecutionPolicies:    executionPolicyArgs(args),
				}
				if binding, ok := args["workspace"].(map[string]any); ok {
					request.Workspace = &domain.WorkspaceBinding{
						HostID:           asString(binding["host_id"]),
						WorkspaceID:      asString(binding["workspace_id"]),
						ClientInstanceID: asString(binding["client_instance_id"]),
					}
				}
				if id := stringArg(args, "task_id"); len(id) > 0 && id[0] != "" {
					value := domain.TaskID(id[0])
					request.TaskID = &value
					result, err := deps.Claims.Claim(ctx, principal, request)
					if err != nil {
						return nil, err
					}
					return result, nil
				}
				result, err := deps.Claims.ClaimNext(ctx, principal, request)
				if err != nil {
					return nil, err
				}
				return result, nil
			},
		},
		{
			name:        "task_heartbeat",
			description: "Extend the lease of the current run.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				return deps.Runs.Heartbeat(ctx, principal, runs.HeartbeatRequest{
					RunID:        domain.RunID(runID),
					FencingToken: domain.FencingToken(intArg(args, "fencing_token")),
					LeaseSeconds: intArg(args, "lease_seconds"),
					RequestKey:   domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_progress",
			description: "Report the progress of a run.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				data, _ := args["data"].(map[string]any)
				return deps.Runs.Progress(ctx, principal, runs.ProgressRequest{
					RunID:         domain.RunID(runID),
					FencingToken:  domain.FencingToken(intArg(args, "fencing_token")),
					ClientEventID: textArg(args, "client_event_id"),
					Message:       textArg(args, "message"),
					Data:          data,
					RenewLease:    boolArg(args, "renew_lease"),
					LeaseSeconds:  intArg(args, "lease_seconds"),
				})
			},
		},
		{
			name:        "task_complete",
			description: "Complete a run with a result.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				result, _ := args["result"].(map[string]any)
				return deps.Runs.Complete(ctx, principal, runs.CompleteRequest{
					RunID:        domain.RunID(runID),
					FencingToken: domain.FencingToken(intArg(args, "fencing_token")),
					Result:       runResult(result),
					RequestKey:   domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_fail",
			description: "Report a failure of a run.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				failure, _ := args["error"].(map[string]any)
				salvaged, _ := args["salvaged"].(map[string]any)
				return deps.Runs.Fail(ctx, principal, runs.FailRequest{
					RunID:        domain.RunID(runID),
					FencingToken: domain.FencingToken(intArg(args, "fencing_token")),
					Error: domain.RunError{
						Code:      asString(failure["code"]),
						Message:   asString(failure["message"]),
						Retryable: asBool(failure["retryable"]),
					},
					Salvaged:   runSalvaged(salvaged),
					RequestKey: domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_block",
			description: "Ask for an intervention and block the task.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				return deps.Runs.Block(ctx, principal, runs.BlockRequest{
					RunID:        domain.RunID(runID),
					FencingToken: domain.FencingToken(intArg(args, "fencing_token")),
					Reason:       textArg(args, "reason"),
					RequestKey:   domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_release",
			description: "Return the task to the queue.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				return deps.Runs.Release(ctx, principal, runs.ReleaseRequest{
					RunID:        domain.RunID(runID),
					FencingToken: domain.FencingToken(intArg(args, "fencing_token")),
					Reason:       textArg(args, "reason"),
					RequestKey:   domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_cancel",
			description: "Cancel a task.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				return deps.Commands.Cancel(ctx, principal, commands.CancelRequest{
					TaskID:     domain.TaskID(id),
					Reason:     textArg(args, "reason"),
					RequestKey: domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_resolve",
			description: "Resolve a blocked task.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				return deps.Commands.Resolve(ctx, principal, commands.ResolveRequest{
					TaskID:     domain.TaskID(id),
					Decision:   textArg(args, "decision"),
					RequestKey: domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_requeue",
			description: "Requeue a failed, cancelled or blocked task.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				return deps.Commands.Requeue(ctx, principal, commands.RequeueRequest{
					TaskID:             domain.TaskID(id),
					AdditionalAttempts: intArg(args, "additional_attempts"),
					Reason:             textArg(args, "reason"),
					RequestKey:         domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_review",
			description: "Approve a result or request changes. task_revision is the content revision checked by the reviewer (Run.task_revision / the task content_revision), not the lifecycle revision.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				findings := make([]domain.ReviewFinding, 0)
				if list, ok := args["findings"].([]any); ok {
					for _, item := range list {
						finding, ok := item.(map[string]any)
						if !ok {
							continue
						}
						findingID := domain.NewReviewFindingID()
						if raw := asString(finding["id"]); strings.TrimSpace(raw) != "" {
							findingID = domain.ReviewFindingID(raw)
						}
						findings = append(findings, domain.ReviewFinding{
							ID:       findingID,
							Severity: asString(finding["severity"]),
							Path:     asString(finding["path"]),
							Line:     asInt(finding["line"]),
							Body:     asString(finding["body"]),
							Required: asBool(finding["required"]),
						})
					}
				}
				resolvedFindingIDs := make([]domain.ReviewFindingID, 0)
				if list, ok := args["resolved_finding_ids"].([]any); ok {
					for _, item := range list {
						resolvedFindingIDs = append(resolvedFindingIDs,
							domain.ReviewFindingID(asString(item)))
					}
				}
				return deps.Commands.Review(ctx, principal, commands.ReviewRequest{
					TaskID:       domain.TaskID(id),
					RunID:        domain.RunID(runID),
					TaskRevision: int64Arg(args, "task_revision"),
					HeadCommit:   textArg(args, "head_commit"),
					Decision:     domain.ReviewDecision(textArg(args, "decision")),
					Summary:      textArg(args, "summary"),
					Findings:     findings,
					// ResolvedFindingIDs is validated in the command
					// transaction against the latest previous
					// changes_requested review (FIND-014).
					ResolvedFindingIDs: resolvedFindingIDs,
					RequestKey:         domain.RequestKey(textArg(args, "request_key")),
				})
			},
		},
		{
			name:        "task_comment_create",
			description: "Add an immutable comment to a task. Requires the tasks:comment scope; author_id, id and created_at are server-set and must not be passed.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				if deps.Comments == nil {
					return nil, domain.NewError(domain.CodeInternal,
						"the comments service is not configured")
				}
				// Server-set fields are rejected, never silently ignored
				// (SPEC §9.4 CMT-001).
				for _, name := range []string{"author_id", "id", "created_at"} {
					if _, present := args[name]; present {
						return nil, domain.NewError(domain.CodeInvalidRequest,
							"the argument %q must not be set", name)
					}
				}
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				// The body is passed exactly as sent: leading and trailing
				// whitespace is content, not transport trimming.
				request := comments.CreateRequest{
					TaskID:     domain.TaskID(id),
					Body:       asString(args["body"]),
					RequestKey: domain.RequestKey(textArg(args, "request_key")),
				}
				if raw, present := args["run_id"]; present {
					value := domain.RunID(asString(raw))
					request.RunID = &value
				}
				if raw, present := args["review_id"]; present {
					value := domain.ReviewID(asString(raw))
					request.ReviewID = &value
				}
				if raw, present := args["finding_id"]; present {
					value := domain.ReviewFindingID(asString(raw))
					request.FindingID = &value
				}
				comment, err := deps.Comments.Create(ctx, principal, request)
				if err != nil {
					return nil, err
				}
				return map[string]any{"comment": comment}, nil
			},
		},
		{
			name:        "task_comments_list",
			description: "List the comments of a task, newest first, with an opaque keyset cursor.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				if deps.Comments == nil {
					return nil, domain.NewError(domain.CodeInternal,
						"the comments service is not configured")
				}
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				limit, err := optionalIntArg(args, "limit", 1, comments.MaxPageLimit)
				if err != nil {
					return nil, err
				}
				pageLimit := comments.DefaultPageLimit
				if limit != nil {
					pageLimit = *limit
				}
				page, err := deps.Comments.List(ctx, principal, domain.TaskID(id),
					textArg(args, "cursor"), pageLimit)
				if err != nil {
					return nil, err
				}
				var next any
				if page.NextCursor != nil {
					next = page.NextCursor.String()
				}
				return map[string]any{
					"comments": page.Comments, "next_cursor": next,
				}, nil
			},
		},
		{
			name:        "run_git_handoff_get",
			description: "Get the Git handoff of a run without credentials.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				return deps.Runs.GitHandoff(ctx, principal, domain.RunID(runID))
			},
		},
		{
			name:        "artifact_put",
			description: "Store a small artifact of a run. The content is base64 encoded and the artifact is finalized atomically.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				runID, err := idArg(args, "run_id")
				if err != nil {
					return nil, err
				}
				name := textArg(args, "name")
				if name == "" {
					return nil, domain.NewError(domain.CodeInvalidRequest,
						"the argument \"name\" is required")
				}
				encoded := textArg(args, "content")
				if encoded == "" {
					return nil, domain.NewError(domain.CodeInvalidRequest,
						"the argument \"content\" is required")
				}
				content, err := base64.StdEncoding.DecodeString(encoded)
				if err != nil {
					return nil, domain.NewError(domain.CodeInvalidRequest,
						"the content is not valid base64")
				}
				if int64(len(content)) > deps.Limits.MaxArtifactBytes {
					return nil, domain.NewError(domain.CodeArtifactTooLarge,
						"the artifact exceeds the limit of %d bytes of the MCP profile",
						deps.Limits.MaxArtifactBytes).
						WithDetail("size", len(content)).
						WithDetail("limit", deps.Limits.MaxArtifactBytes)
				}

				key := textArg(args, "request_key")
				if key == "" {
					return nil, domain.NewError(domain.CodeInvalidRequest,
						"request_key is required for an artifact upload")
				}

				artifact, err := deps.Artifacts.Create(ctx, principal, artifacts.CreateRequest{
					RunID:        domain.RunID(runID),
					FencingToken: domain.FencingToken(int64Arg(args, "fencing_token")),
					Name:         name,
					MediaType:    textArg(args, "media_type"),
					Content:      bytes.NewReader(content),
					RequestKey:   domain.RequestKey(key),
					Small:        true,
					// The fingerprint of an MCP upload uses the tool name,
					// not the REST route (SPEC IDEM-001), so the same key
					// over another transport is a conflict.
					Transport: artifacts.TransportMCP,
					Tool:      artifacts.MCPTool,
				})
				if err != nil {
					return nil, err
				}

				finalized, err := deps.Artifacts.Finalize(ctx, principal, artifacts.FinalizeRequest{
					ArtifactID: artifact.ID,
					SHA256:     textArg(args, "sha256"),
					// The request key ties the finalization to the same
					// one-shot operation. An idempotent finalization of an
					// already finalized artifact uses it to check that the
					// key belongs to the idempotency record of this
					// artifact and fails with forbidden otherwise.
					RequestKey: domain.RequestKey(key),
				})
				if err != nil {
					// A replay resolves the stored artifact before the
					// ownership checks. A failure to publish it is returned
					// as is, exactly like the REST transport: the tool never
					// reports a staged artifact as a success.
					return nil, err
				}
				return finalized, nil
			},
		},
		{
			name:        "artifact_get",
			description: "Get the metadata and the base64 content of a small artifact.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				id, err := idArg(args, "artifact_id")
				if err != nil {
					return nil, err
				}
				artifact, content, err := deps.Artifacts.Get(ctx, principal, domain.ArtifactID(id))
				if err != nil {
					return nil, err
				}
				defer func() { _ = content.Close() }()

				if artifact.Size > deps.Limits.MaxArtifactBytes {
					// The metadata is returned, but the content stays
					// unavailable for an MCP-only client.
					return nil, domain.NewError(domain.CodeArtifactTooLarge,
						"the artifact is too large for the MCP profile").
						WithDetail("artifact_id", string(artifact.ID)).
						WithDetail("size", artifact.Size).
						WithDetail("limit", deps.Limits.MaxArtifactBytes)
				}

				raw, err := io.ReadAll(io.LimitReader(content, deps.Limits.MaxArtifactBytes+1))
				if err != nil {
					return nil, err
				}
				return map[string]any{
					"artifact": artifact,
					"content":  base64.StdEncoding.EncodeToString(raw),
				}, nil
			},
		},
		{
			name:        "event_list",
			description: "Read the events of the project after a cursor.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				filter := eventstore.Filter{
					After: postgres.EventCursor(int64Arg(args, "after")),
					Limit: intArg(args, "limit"),
				}
				if id := stringArg(args, "task_id"); len(id) > 0 && id[0] != "" {
					value := domain.TaskID(id[0])
					filter.TaskID = &value
				}
				if id := stringArg(args, "run_id"); len(id) > 0 && id[0] != "" {
					value := domain.RunID(id[0])
					filter.RunID = &value
				}
				list, err := deps.Runs.Events(ctx, principal, filter)
				if err != nil {
					return nil, err
				}
				return map[string]any{"events": list}, nil
			},
		},
	}

	for _, item := range tools {
		mcp.AddTool(server, &mcp.Tool{
			Name:        item.name,
			Description: item.description,
		}, func(ctx context.Context, request *mcp.CallToolRequest,
			input map[string]any) (*mcp.CallToolResult, any, error) {

			// The rate limit belongs to the identity, so it is checked
			// per call and not per connection.
			if allowed, retryAfter := deps.RateLimiter.Allow(string(principal.AgentID)); !allowed {
				return errorResult(domain.NewError(domain.CodeRateLimited,
					"the identity exceeded the request rate of %d requests per minute",
					deps.Limits.RateLimitPerMinute).
					WithDetail("retry_after_seconds", int(retryAfter.Seconds())+1)), nil, nil
			}

			output, err := item.handler(ctx, principal, input)
			if err != nil {
				return errorResult(err), nil, nil
			}
			return nil, output, nil
		})
	}
}

// errorResult renders a domain error as a tool error.
//
// The stable error code stays machine readable, so an agent can react to it
// without parsing a message.
func errorResult(err error) *mcp.CallToolResult {
	domErr, ok := domain.AsError(err)
	if !ok {
		return &mcp.CallToolResult{
			IsError: true,
			Content: []mcp.Content{&mcp.TextContent{
				Text: fmt.Sprintf("%s: %s", domain.CodeInternal, err.Error()),
			}},
		}
	}

	encoded, marshalErr := json.Marshal(map[string]any{
		"code":    string(domErr.Code),
		"message": domErr.Message,
		"details": domErr.Details,
	})
	if marshalErr != nil {
		encoded = []byte(domErr.Message)
	}
	return &mcp.CallToolResult{
		IsError: true,
		Content: []mcp.Content{&mcp.TextContent{Text: string(encoded)}},
	}
}

// createRequest converts the arguments of a task creation.
func createRequest(args map[string]any) (tasks.CreateRequest, error) {
	dependencies := make([]domain.TaskID, 0)
	for _, value := range stringArg(args, "depends_on") {
		dependencies = append(dependencies, domain.TaskID(value))
	}

	request := tasks.CreateRequest{
		Title:                textArg(args, "title"),
		Instructions:         textArg(args, "instructions"),
		AcceptanceCriteria:   stringArg(args, "acceptance_criteria"),
		DependsOn:            dependencies,
		Priority:             intArg(args, "priority"),
		RequiredCapabilities: capabilityArgs(args),
		ExecutionPolicy:      domain.ExecutionPolicy(textArg(args, "execution_policy")),
		ReviewPolicy:         domain.ReviewPolicy(textArg(args, "review_policy")),
		WorkspaceMode:        domain.WorkspaceMode(textArg(args, "workspace_mode")),
		ExclusiveResources:   stringArg(args, "exclusive_resources"),
		MaxAttempts:          intArg(args, "max_attempts"),
		LeaseSeconds:         intArg(args, "lease_seconds"),
		Context:              mapArg(args, "context"),
		BaseCommit:           textArg(args, "base_commit"),
		AssignmentPolicy:     domain.AssignmentPolicy(textArg(args, "assignment_policy")),
		IntegrationManifest:  manifestArg(args),
		RequestKey:           domain.RequestKey(textArg(args, "request_key")),
	}
	if value := stringArg(args, "git_profile_id"); len(value) > 0 && value[0] != "" {
		profile := domain.GitProfileID(value[0])
		request.GitProfileID = &profile
	}
	if value := stringArg(args, "preferred_agent_id"); len(value) > 0 && value[0] != "" {
		agent := domain.AgentID(value[0])
		request.PreferredAgentID = &agent
	}
	return request, nil
}

// manifestArg converts the integration manifest of the arguments.
//
// The manifest names the direct Git dependencies of the task and stays self
// reported until a reviewer or a CI verifies the integration commit.
func manifestArg(args map[string]any) *domain.IntegrationManifest {
	value, ok := args["integration_manifest"].(map[string]any)
	if !ok {
		return nil
	}
	manifest := &domain.IntegrationManifest{
		TargetBaseCommit:  asString(value["target_base_commit"]),
		IntegrationCommit: asString(value["integration_commit"]),
		Checks:            stringArg(value, "checks"),
		Verification:      domain.VerificationLevel(asString(value["verification"])),
	}
	if list, ok := value["input_results"].([]any); ok {
		for _, item := range list {
			input, ok := item.(map[string]any)
			if !ok {
				continue
			}
			manifest.InputResults = append(manifest.InputResults, domain.GitInputResult{
				RunID:      domain.RunID(asString(input["run_id"])),
				HeadCommit: asString(input["head_commit"]),
			})
		}
	}
	return manifest
}

// runSalvaged converts the arguments of a failure that carries the Git work
// of the failed attempt.
//
// An empty block is not a salvage: the failure is reported as before.
func runSalvaged(args map[string]any) *domain.RunSalvaged {
	if len(args) == 0 {
		return nil
	}
	salvaged := &domain.RunSalvaged{
		BaseCommit: asString(args["base_commit"]),
		HeadCommit: asString(args["head_commit"]),
		ResultRef:  asString(args["result_ref"]),
		Delivery:   asString(args["delivery"]),
	}
	if id := asString(args["bundle_artifact_id"]); id != "" {
		value := domain.ArtifactID(id)
		salvaged.BundleArtifactID = &value
	}
	if salvaged.Empty() {
		return nil
	}
	return salvaged
}

// runResult converts the arguments of a completion.
func runResult(args map[string]any) domain.RunResult {
	result := domain.RunResult{
		Outcome: textArg(args, "outcome"),
		Summary: textArg(args, "summary"),
	}
	if list, ok := args["checks"].([]any); ok {
		for _, item := range list {
			check, ok := item.(map[string]any)
			if !ok {
				continue
			}
			result.Checks = append(result.Checks, domain.Check{
				Name:    asString(check["name"]),
				Status:  asString(check["status"]),
				Details: asString(check["details"]),
			})
		}
	}
	if list, ok := args["artifacts"].([]any); ok {
		for _, item := range list {
			artifact, ok := item.(map[string]any)
			if !ok {
				continue
			}
			result.Artifacts = append(result.Artifacts, domain.ArtifactRef{
				ArtifactID: domain.ArtifactID(asString(artifact["artifact_id"])),
				RunID:      domain.RunID(asString(artifact["run_id"])),
				Name:       asString(artifact["name"]),
				MediaType:  asString(artifact["media_type"]),
				Size:       int64(asInt(artifact["size"])),
				SHA256:     asString(artifact["sha256"]),
			})
		}
	}
	if git, ok := args["git"].(map[string]any); ok {
		parsed := &domain.GitResult{
			Kind:         asString(git["kind"]),
			Delivery:     asString(git["delivery"]),
			GitProfileID: domain.GitProfileID(asString(git["git_profile_id"])),
			BaseCommit:   asString(git["base_commit"]),
			HeadCommit:   asString(git["head_commit"]),
			ResultRef:    asString(git["result_ref"]),
			TargetBranch: asString(git["target_branch"]),
			Checks:       stringArg(git, "checks"),
			Verification: domain.VerificationLevel(asString(git["verification"])),
		}
		if value := asString(git["bundle_artifact_id"]); value != "" {
			artifact := domain.ArtifactID(value)
			parsed.BundleArtifactID = &artifact
		}
		result.Git = parsed
	}
	return result
}

// idArg returns a required identifier argument.
func idArg(args map[string]any, name string) (string, error) {
	value := strings.TrimSpace(asString(args[name]))
	if value == "" {
		return "", domain.NewError(domain.CodeInvalidRequest,
			"the argument %q is required", name)
	}
	return value, nil
}

// textArg returns a single string argument.
func textArg(args map[string]any, name string) string {
	value := strings.TrimSpace(asString(args[name]))
	if value == "" {
		return ""
	}
	return value
}

// stringArg returns a list of string arguments.
func stringArg(args map[string]any, name string) []string {
	list, ok := args[name].([]any)
	if !ok {
		if value, ok := args[name].(string); ok && value != "" {
			return []string{value}
		}
		return nil
	}
	out := make([]string, 0, len(list))
	for _, item := range list {
		if value, ok := item.(string); ok {
			out = append(out, value)
		}
	}
	return out
}

// capabilityArgs returns the capabilities of an argument list.
func capabilityArgs(args map[string]any) []domain.Capability {
	values := stringArg(args, "required_capabilities")
	out := make([]domain.Capability, 0, len(values))
	for _, value := range values {
		out = append(out, domain.Capability(value))
	}
	return out
}

// executionPolicyArgs returns the execution policies of an argument list.
func executionPolicyArgs(args map[string]any) []domain.ExecutionPolicy {
	values := stringArg(args, "execution_policies")
	out := make([]domain.ExecutionPolicy, 0, len(values))
	for _, value := range values {
		out = append(out, domain.ExecutionPolicy(value))
	}
	return out
}

// mapArg returns a map argument.
func mapArg(args map[string]any, name string) map[string]any {
	value, _ := args[name].(map[string]any)
	return value
}

// optionalIntArg validates an optional integer argument within
// [minimum, maximum] and returns nil when the argument is absent.
func optionalIntArg(args map[string]any, name string, minimum, maximum int) (*int, error) {
	raw, present := args[name]
	if !present {
		return nil, nil
	}
	var value int
	switch typed := raw.(type) {
	case float64:
		if typed != float64(int64(typed)) {
			return nil, domain.NewError(domain.CodeInvalidRequest,
				"%s must be an integer between %d and %d", name, minimum, maximum)
		}
		value = int(typed)
	case int:
		value = typed
	case int64:
		value = int(typed)
	default:
		return nil, domain.NewError(domain.CodeInvalidRequest,
			"%s must be an integer between %d and %d", name, minimum, maximum)
	}
	if value < minimum || value > maximum {
		return nil, domain.NewError(domain.CodeInvalidRequest,
			"%s must be an integer between %d and %d", name, minimum, maximum)
	}
	return &value, nil
}

// intArg returns an integer argument.
func intArg(args map[string]any, name string) int {
	return int(int64Arg(args, name))
}

// int64Arg returns an int64 argument.
func int64Arg(args map[string]any, name string) int64 {
	switch value := args[name].(type) {
	case float64:
		return int64(value)
	case int:
		return int64(value)
	case int64:
		return value
	default:
		return 0
	}
}

// boolArg returns a boolean argument.
func boolArg(args map[string]any, name string) bool {
	value, _ := args[name].(bool)
	return value
}

// asString returns a string argument.
func asString(value any) string {
	switch typed := value.(type) {
	case string:
		return typed
	case nil:
		return ""
	default:
		return fmt.Sprintf("%v", typed)
	}
}

// asInt returns an integer argument.
func asInt(value any) int {
	switch typed := value.(type) {
	case float64:
		return int(typed)
	case int:
		return typed
	case int64:
		return int(typed)
	default:
		return 0
	}
}

// asBool returns a boolean argument.
func asBool(value any) bool {
	value2, _ := value.(bool)
	return value2
}
