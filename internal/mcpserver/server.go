// Package mcpserver implements the Remote MCP profile of TaskMesh.
//
// The MCP tools are thin adapters over the application services: the same
// model, the same state machine and the same errors as the REST profile
// (SPEC §21). A tool never starts a harness and never contains
// harness-specific logic.
package mcpserver

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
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
	// Artifacts is the artifact service.
	Artifacts *artifacts.Service
	// Auth authenticates the requests.
	Auth *auth.Authenticator
	// Instructions are the harness-neutral agent instructions.
	Instructions string
}

// Handler builds the Streamable HTTP handler of the MCP profile.
//
// The identity is resolved from the bearer token of the HTTP request, so the
// MCP profile uses exactly the same authorization as the REST profile.
func Handler(deps Dependencies) http.Handler {
	return mcp.NewStreamableHTTPHandler(func(r *http.Request) *mcp.Server {
		principal, err := deps.Auth.Authenticate(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			// An unauthenticated request gets a server without tools: the
			// transport rejects the call before it reaches the domain.
			return newServer(deps, nil)
		}
		return newServer(deps, principal)
	}, nil)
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
				if parent := stringArg(args, "parent_task_id"); len(parent) > 0 && parent[0] != "" {
					value := domain.TaskID(parent[0])
					filter.ParentTaskID = &value
				}
				list, _, err := deps.Tasks.List(ctx, principal, filter)
				if err != nil {
					return nil, err
				}
				return map[string]any{"tasks": list}, nil
			},
		},
		{
			name:        "task_get",
			description: "Get a task with its dependencies and scheduling diagnostics.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				id, err := idArg(args, "task_id")
				if err != nil {
					return nil, err
				}
				task, err := deps.Tasks.Get(ctx, principal, domain.TaskID(id))
				if err != nil {
					return nil, err
				}
				diagnostics, err := deps.Tasks.Diagnostics(ctx, principal, task.ID)
				if err != nil {
					return nil, err
				}
				dependencies, err := deps.Tasks.Dependencies(ctx, principal, task.ID)
				if err != nil {
					return nil, err
				}
				return map[string]any{
					"task": task, "diagnostics": diagnostics,
					"dependencies": dependencies,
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
			name:        "task_claim",
			description: "Claim a task or the next suitable task of the project.",
			handler: func(ctx context.Context, principal *auth.Principal,
				args map[string]any) (any, error) {
				request := claim.Request{
					RequestKey:           domain.RequestKey(textArg(args, "request_key")),
					ClientInstanceID:     textArg(args, "client_instance_id"),
					RequiredCapabilities: capabilityArgs(args),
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
				return deps.Runs.Fail(ctx, principal, runs.FailRequest{
					RunID:        domain.RunID(runID),
					FencingToken: domain.FencingToken(intArg(args, "fencing_token")),
					Error: domain.RunError{
						Code:      asString(failure["code"]),
						Message:   asString(failure["message"]),
						Retryable: asBool(failure["retryable"]),
					},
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
			description: "Approve a result or request changes.",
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
						findings = append(findings, domain.ReviewFinding{
							ID:       domain.NewReviewFindingID(),
							Severity: asString(finding["severity"]),
							Path:     asString(finding["path"]),
							Line:     asInt(finding["line"]),
							Body:     asString(finding["body"]),
							Required: asBool(finding["required"]),
						})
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
					RequestKey:   domain.RequestKey(textArg(args, "request_key")),
				})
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
			name:        "run_events_list",
			description: "Read the events of a task or a run after a cursor.",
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

// mapArg returns a map argument.
func mapArg(args map[string]any, name string) map[string]any {
	value, _ := args[name].(map[string]any)
	return value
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
