package httpapi

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"time"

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

// Limits are the limits of the HTTP transport.
//
// The values come from the configuration of the deployment, so an operator
// can bound the request size and the request rate without a rebuild.
type Limits struct {
	// MaxRequestBytes bounds the body of a request.
	MaxRequestBytes int64
	// Timeout bounds the duration of a request.
	Timeout time.Duration
	// RateLimitPerMinute is the number of requests of an identity in one
	// minute. Zero disables the limit.
	RateLimitPerMinute int
	// RateBurst is the largest number of requests of an identity that are
	// accepted at once.
	RateBurst int
	// MaxArtifactBytes bounds the content of an artifact upload.
	MaxArtifactBytes int64
	// MaxArtifactRequestBytes bounds the whole multipart body of an
	// artifact upload. It is larger than MaxArtifactBytes, because the
	// body carries the multipart framing as well.
	MaxArtifactRequestBytes int64
}

// Dependencies are the services of the HTTP transport.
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
	// that predates comments; the comment endpoints then refuse with
	// internal_error instead of panicking.
	Comments *comments.Service
	// Artifacts is the artifact service.
	Artifacts *artifacts.Service
	// Auth authenticates the requests.
	Auth *auth.Authenticator
	// Health serves the liveness and readiness endpoints.
	Health *app.HealthHandler
	// Limits are the limits of the transport.
	Limits Limits
	// RateLimiter bounds the request rate of an identity.
	RateLimiter *ratelimit.Limiter
}

// Routes returns the routes of the API.
//
// The list is used by the contract test: the OpenAPI document and the
// registered routes must not diverge (SPEC §20 CONN-002).
func Routes(deps Dependencies) []string {
	_, routes := newMux(deps)
	sort.Strings(routes)
	return routes
}

// newMux builds the router of the API and returns the registered routes.
func newMux(deps Dependencies) (*http.ServeMux, []string) {
	mux := http.NewServeMux()
	routes := make([]string, 0, 32)

	register := func(pattern string, h http.Handler) {
		mux.Handle(pattern, h)
		routes = append(routes, pattern)
	}
	registerFunc := func(pattern string, h http.HandlerFunc) {
		mux.HandleFunc(pattern, h)
		routes = append(routes, pattern)
	}

	registerFunc("GET /healthz", deps.Health.Liveness)
	registerFunc("GET /readyz", deps.Health.Readiness)

	handler := &handler{deps: deps, maxBodyBytes: deps.Limits.MaxRequestBytes}

	register("POST /v1/tasks", handler.authenticated(handler.createTask))
	register("GET /v1/tasks", handler.authenticated(handler.listTasks))
	register("GET /v1/tasks/{id}", handler.authenticated(handler.getTask))
	register("PATCH /v1/tasks/{id}", handler.authenticated(handler.updateTask))
	register("POST /v1/tasks/{id}/subtasks", handler.authenticated(handler.createSubtask))
	register("POST /v1/tasks/{id}/dependencies", handler.authenticated(handler.addDependency))
	register("DELETE /v1/tasks/{id}/dependencies", handler.authenticated(handler.removeDependency))
	register("POST /v1/tasks/{id}/cancel", handler.authenticated(handler.cancelTask))
	register("POST /v1/tasks/{id}/resolve", handler.authenticated(handler.resolveTask))
	register("POST /v1/tasks/{id}/requeue", handler.authenticated(handler.requeueTask))
	register("POST /v1/tasks/{id}/review", handler.authenticated(handler.reviewTask))
	register("POST /v1/tasks/{id}/comments", handler.authenticated(handler.createComment))
	register("GET /v1/tasks/{id}/comments", handler.authenticated(handler.listComments))
	register("POST /v1/claims", handler.authenticated(handler.claim))
	register("POST /v1/runs/{id}/heartbeat", handler.authenticated(handler.heartbeat))
	register("POST /v1/runs/{id}/events", handler.authenticated(handler.progress))
	register("POST /v1/runs/{id}/complete", handler.authenticated(handler.complete))
	register("POST /v1/runs/{id}/fail", handler.authenticated(handler.fail))
	register("POST /v1/runs/{id}/block", handler.authenticated(handler.block))
	register("POST /v1/runs/{id}/release", handler.authenticated(handler.release))
	register("GET /v1/runs/{id}/git-handoff", handler.authenticated(handler.gitHandoff))
	register("POST /v1/runs/{id}/artifacts", handler.authenticated(handler.uploadArtifact))
	register("GET /v1/artifacts/{id}", handler.authenticated(handler.getArtifact))
	register("GET /v1/artifacts/{id}/content", handler.authenticated(handler.downloadArtifact))
	register("GET /v1/events", handler.authenticated(handler.listEvents))

	return mux, routes
}

// New builds the HTTP handler of the API.
//
// The middleware chain bounds the request size and the request rate before
// the request reaches the domain.
func New(deps Dependencies) http.Handler {
	mux, _ := newMux(deps)

	var chain http.Handler = mux
	chain = app.RequestIDMiddleware(chain)
	if deps.Limits.Timeout > 0 {
		chain = app.TimeoutMiddleware(deps.Limits.Timeout)(chain)
	}
	if deps.Limits.MaxRequestBytes > 0 {
		chain = limitRequestBody(deps.Limits.MaxRequestBytes)(chain)
	}
	return chain
}

// limitRequestBody bounds the body of a request.
//
// An artifact upload is exempt: its multipart body carries the content and
// the framing, so it is bounded by the artifact transport limit of the
// upload handler instead of the general JSON limit.
func limitRequestBody(limit int64) func(http.Handler) http.Handler {
	limited := app.BodyLimitMiddleware(limit)
	return func(next http.Handler) http.Handler {
		bounded := limited(next)
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if isArtifactUpload(r) {
				next.ServeHTTP(w, r)
				return
			}
			bounded.ServeHTTP(w, r)
		})
	}
}

// isArtifactUpload reports whether the request is a REST artifact upload.
func isArtifactUpload(r *http.Request) bool {
	if r.Method != http.MethodPost {
		return false
	}
	return strings.HasPrefix(r.URL.Path, "/v1/runs/") &&
		strings.HasSuffix(r.URL.Path, "/artifacts")
}

// handler holds the services of the API.
type handler struct {
	deps Dependencies
	// maxBodyBytes bounds the JSON body of a request.
	maxBodyBytes int64
}

// principalKey is the context key of the authenticated identity.
type principalKey struct{}

// authenticated wraps a handler with the bearer authentication.
//
// The rate limit is checked after the authentication, because the limit
// belongs to the identity and not to the connection.
func (h *handler) authenticated(next func(http.ResponseWriter, *http.Request, *auth.Principal)) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		principal, err := h.deps.Auth.Authenticate(r.Context(), r.Header.Get("Authorization"))
		if err != nil {
			writeError(w, err)
			return
		}
		if allowed, retryAfter := h.deps.RateLimiter.Allow(string(principal.AgentID)); !allowed {
			w.Header().Set("Retry-After", strconv.Itoa(int(retryAfter.Seconds())+1))
			writeError(w, domain.NewError(domain.CodeRateLimited,
				"the identity exceeded the request rate of %d requests per minute",
				h.deps.Limits.RateLimitPerMinute).
				WithDetail("retry_after_seconds", int(retryAfter.Seconds())+1))
			return
		}
		next(w, r, principal)
	})
}

// taskCreateBody is the body of a task creation.
type taskCreateBody struct {
	Title                string         `json:"title"`
	Instructions         string         `json:"instructions"`
	AcceptanceCriteria   []string       `json:"acceptance_criteria"`
	DependsOn            []string       `json:"depends_on"`
	Priority             int            `json:"priority"`
	RequiredCapabilities []string       `json:"required_capabilities"`
	ExecutionPolicy      string         `json:"execution_policy"`
	ReviewPolicy         string         `json:"review_policy"`
	WorkspaceMode        string         `json:"workspace_mode"`
	ExclusiveResources   []string       `json:"exclusive_resources"`
	MaxAttempts          int            `json:"max_attempts"`
	LeaseSeconds         int            `json:"lease_seconds"`
	AvailableAt          *string        `json:"available_at"`
	Context              map[string]any `json:"context"`
	GitProfileID         *string        `json:"git_profile_id"`
	BaseCommit           string         `json:"base_commit"`
	AssignmentPolicy     string         `json:"assignment_policy"`
	PreferredAgentID     *string        `json:"preferred_agent_id"`
	PreferredUntil       *string        `json:"preferred_until"`
	IntegrationManifest  *manifestBody  `json:"integration_manifest"`
	RequestKey           string         `json:"request_key"`
}

// createTask answers POST /v1/tasks.
func (h *handler) createTask(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	var body taskCreateBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	request, err := body.toCreateRequest(requestKey(r, body.RequestKey))
	if err != nil {
		writeError(w, err)
		return
	}

	task, err := h.deps.Tasks.Create(r.Context(), principal, request)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, task)
}

// manifestBody is the integration manifest of a task.
//
// The manifest is registered by an external integrator and stays self
// reported: the server cannot prove the ancestry of the integration commit
// from a single SHA.
type manifestBody struct {
	InputResults      []inputResultBody `json:"input_results"`
	TargetBaseCommit  string            `json:"target_base_commit"`
	IntegrationCommit string            `json:"integration_commit"`
	Checks            []string          `json:"checks"`
	Verification      string            `json:"verification"`
}

// toDomain converts the body of an integration manifest.
func (b *manifestBody) toDomain() *domain.IntegrationManifest {
	if b == nil {
		return nil
	}
	manifest := &domain.IntegrationManifest{
		TargetBaseCommit:  b.TargetBaseCommit,
		IntegrationCommit: b.IntegrationCommit,
		Checks:            b.Checks,
		Verification:      domain.VerificationLevel(b.Verification),
	}
	for _, input := range b.InputResults {
		manifest.InputResults = append(manifest.InputResults, domain.GitInputResult{
			RunID:      domain.RunID(input.RunID),
			HeadCommit: input.HeadCommit,
		})
	}
	return manifest
}

// toCreateRequest converts the body of a task creation.
func (b taskCreateBody) toCreateRequest(key domain.RequestKey) (tasks.CreateRequest, error) {
	dependencies := make([]domain.TaskID, 0, len(b.DependsOn))
	for _, value := range b.DependsOn {
		dependencies = append(dependencies, domain.TaskID(value))
	}

	request := tasks.CreateRequest{
		Title:                b.Title,
		Instructions:         b.Instructions,
		AcceptanceCriteria:   b.AcceptanceCriteria,
		DependsOn:            dependencies,
		Priority:             b.Priority,
		RequiredCapabilities: capabilitySlice(b.RequiredCapabilities),
		ExecutionPolicy:      domain.ExecutionPolicy(b.ExecutionPolicy),
		ReviewPolicy:         domain.ReviewPolicy(b.ReviewPolicy),
		WorkspaceMode:        domain.WorkspaceMode(b.WorkspaceMode),
		ExclusiveResources:   b.ExclusiveResources,
		MaxAttempts:          b.MaxAttempts,
		LeaseSeconds:         b.LeaseSeconds,
		Context:              b.Context,
		BaseCommit:           b.BaseCommit,
		AssignmentPolicy:     domain.AssignmentPolicy(b.AssignmentPolicy),
		IntegrationManifest:  b.IntegrationManifest.toDomain(),
		RequestKey:           key,
	}
	if b.GitProfileID != nil {
		value := domain.GitProfileID(*b.GitProfileID)
		request.GitProfileID = &value
	}
	if b.PreferredAgentID != nil {
		value := domain.AgentID(*b.PreferredAgentID)
		request.PreferredAgentID = &value
	}
	if b.AvailableAt != nil {
		parsed, err := parseTime(*b.AvailableAt)
		if err != nil {
			return tasks.CreateRequest{}, err
		}
		request.AvailableAt = &parsed
	}
	if b.PreferredUntil != nil {
		parsed, err := parseTime(*b.PreferredUntil)
		if err != nil {
			return tasks.CreateRequest{}, err
		}
		request.PreferredUntil = &parsed
	}
	return request, nil
}

// listTasks answers GET /v1/tasks.
func (h *handler) listTasks(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	filter := tasks.ListFilter{
		Limit: queryInt(r, "limit", 0),
	}

	statuses := stringSlice(r.URL.Query().Get("status"))
	for _, status := range statuses {
		filter.Statuses = append(filter.Statuses, domain.TaskStatus(status))
	}
	if parent := strings.TrimSpace(r.URL.Query().Get("parent_task_id")); parent != "" {
		value := domain.TaskID(parent)
		filter.ParentTaskID = &value
	}
	if only := strings.TrimSpace(r.URL.Query().Get("only_subtasks")); only == "true" {
		filter.OnlySubtasks = true
	}
	if cursor := strings.TrimSpace(r.URL.Query().Get("cursor")); cursor != "" {
		parsed, err := postgres.ParseCursor(cursor)
		if err != nil {
			writeError(w, err)
			return
		}
		filter.Cursor = &parsed
	}

	list, next, err := h.deps.Tasks.List(r.Context(), principal, filter)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"tasks":       list,
		"next_cursor": next.String(),
	})
}

// getTask answers GET /v1/tasks/{id}.
func (h *handler) getTask(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}

	reviewsLimit := 0
	if r.URL.Query().Has("reviews_limit") {
		parsed, err := strconv.Atoi(strings.TrimSpace(r.URL.Query().Get("reviews_limit")))
		if err != nil || parsed < 1 || parsed > tasks.MaxReviewsLimit {
			writeError(w, errorf(domain.CodeInvalidRequest,
				"reviews_limit must be an integer between 1 and %d", tasks.MaxReviewsLimit))
			return
		}
		reviewsLimit = parsed
	}

	// The comments preview is bounded independently of reviews (SPEC §9.4
	// CMT-003): absent selects the default, 0 suppresses the preview.
	var commentsLimit *int
	if r.URL.Query().Has("comments_limit") {
		parsed, err := strconv.Atoi(strings.TrimSpace(r.URL.Query().Get("comments_limit")))
		if err != nil || parsed < 0 || parsed > tasks.MaxCommentsLimit {
			writeError(w, errorf(domain.CodeInvalidRequest,
				"comments_limit must be an integer between 0 and %d", tasks.MaxCommentsLimit))
			return
		}
		commentsLimit = &parsed
	}

	detail, err := h.deps.Tasks.GetDetailWithOptions(r.Context(), principal, domain.TaskID(id), tasks.DetailOptions{
		ReviewsLimit:   reviewsLimit,
		CommentsLimit:  commentsLimit,
		CommentsCursor: strings.TrimSpace(r.URL.Query().Get("comments_cursor")),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	task := detail.Task

	diagnostics, err := h.deps.Tasks.Diagnostics(r.Context(), principal, task.ID)
	if err != nil {
		writeError(w, err)
		return
	}
	dependencies, err := h.deps.Tasks.Dependencies(r.Context(), principal, task.ID)
	if err != nil {
		writeError(w, err)
		return
	}
	runs, err := h.deps.Runs.Runs(r.Context(), principal, task.ID)
	if err != nil {
		writeError(w, err)
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"task":                 task,
		"diagnostics":          diagnostics,
		"dependencies":         dependencies,
		"runs":                 runs,
		"reviews":              detail.Reviews,
		"last_review":          detail.LastReview,
		"comments":             detail.Comments,
		"comments_next_cursor": detail.CommentsNextCursor,
	})
}

// taskUpdateBody is the body of a task update.
type taskUpdateBody struct {
	ExpectedRevision     int64          `json:"expected_revision"`
	Title                *string        `json:"title"`
	Instructions         *string        `json:"instructions"`
	AcceptanceCriteria   []string       `json:"acceptance_criteria"`
	Priority             *int           `json:"priority"`
	RequiredCapabilities []string       `json:"required_capabilities"`
	ExecutionPolicy      *string        `json:"execution_policy"`
	ReviewPolicy         *string        `json:"review_policy"`
	WorkspaceMode        *string        `json:"workspace_mode"`
	ExclusiveResources   []string       `json:"exclusive_resources"`
	MaxAttempts          *int           `json:"max_attempts"`
	AvailableAt          *string        `json:"available_at"`
	Context              map[string]any `json:"context"`
	GitProfileID         *string        `json:"git_profile_id"`
	BaseCommit           *string        `json:"base_commit"`
	AssignmentPolicy     *string        `json:"assignment_policy"`
	PreferredAgentID     *string        `json:"preferred_agent_id"`
	PreferredUntil       *string        `json:"preferred_until"`
	IntegrationManifest  *manifestBody  `json:"integration_manifest"`
	RequestKey           string         `json:"request_key"`
}

// updateTask answers PATCH /v1/tasks/{id}.
func (h *handler) updateTask(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body taskUpdateBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	request := tasks.UpdateRequest{
		TaskID:              domain.TaskID(id),
		ExpectedRevision:    body.ExpectedRevision,
		Title:               body.Title,
		Instructions:        body.Instructions,
		Priority:            body.Priority,
		MaxAttempts:         body.MaxAttempts,
		Context:             body.Context,
		BaseCommit:          body.BaseCommit,
		IntegrationManifest: body.IntegrationManifest.toDomain(),
		RequestKey:          requestKey(r, body.RequestKey),
	}
	if body.AcceptanceCriteria != nil {
		request.AcceptanceCriteria = body.AcceptanceCriteria
	}
	if body.RequiredCapabilities != nil {
		request.RequiredCapabilities = capabilitySlice(body.RequiredCapabilities)
	}
	if body.ExclusiveResources != nil {
		request.ExclusiveResources = body.ExclusiveResources
	}
	if body.ExecutionPolicy != nil {
		value := domain.ExecutionPolicy(*body.ExecutionPolicy)
		request.ExecutionPolicy = &value
	}
	if body.ReviewPolicy != nil {
		value := domain.ReviewPolicy(*body.ReviewPolicy)
		request.ReviewPolicy = &value
	}
	if body.WorkspaceMode != nil {
		value := domain.WorkspaceMode(*body.WorkspaceMode)
		request.WorkspaceMode = &value
	}
	if body.AssignmentPolicy != nil {
		value := domain.AssignmentPolicy(*body.AssignmentPolicy)
		request.AssignmentPolicy = &value
	}
	if body.GitProfileID != nil {
		value := domain.GitProfileID(*body.GitProfileID)
		request.GitProfileID = &value
	}
	if body.PreferredAgentID != nil {
		value := domain.AgentID(*body.PreferredAgentID)
		request.PreferredAgentID = &value
	}
	if body.AvailableAt != nil {
		parsed, err := parseTime(*body.AvailableAt)
		if err != nil {
			writeError(w, err)
			return
		}
		request.AvailableAt = &parsed
	}
	if body.PreferredUntil != nil {
		parsed, err := parseTime(*body.PreferredUntil)
		if err != nil {
			writeError(w, err)
			return
		}
		request.PreferredUntil = &parsed
	}

	task, err := h.deps.Tasks.Update(r.Context(), principal, request)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

// createSubtask answers POST /v1/tasks/{id}/subtasks.
func (h *handler) createSubtask(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body taskCreateBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}
	request, err := body.toCreateRequest(requestKey(r, body.RequestKey))
	if err != nil {
		writeError(w, err)
		return
	}

	task, err := h.deps.Tasks.CreateSubtask(r.Context(), principal, domain.TaskID(id), request)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, task)
}

// dependencyBody is the body of a dependency change.
type dependencyBody struct {
	DependsOnID string `json:"depends_on_id"`
}

// addDependency answers POST /v1/tasks/{id}/dependencies.
func (h *handler) addDependency(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body dependencyBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}
	if strings.TrimSpace(body.DependsOnID) == "" {
		writeError(w, errorf(domain.CodeInvalidRequest, "depends_on_id is required"))
		return
	}

	task, err := h.deps.Tasks.AddDependency(r.Context(), principal,
		domain.TaskID(id), domain.TaskID(body.DependsOnID))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

// removeDependency answers DELETE /v1/tasks/{id}/dependencies.
func (h *handler) removeDependency(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body dependencyBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}
	if strings.TrimSpace(body.DependsOnID) == "" {
		writeError(w, errorf(domain.CodeInvalidRequest, "depends_on_id is required"))
		return
	}

	task, err := h.deps.Tasks.RemoveDependency(r.Context(), principal,
		domain.TaskID(id), domain.TaskID(body.DependsOnID))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

// cancelBody is the body of a cancel command.
type cancelBody struct {
	Reason     string `json:"reason"`
	RequestKey string `json:"request_key"`
}

// cancelTask answers POST /v1/tasks/{id}/cancel.
func (h *handler) cancelTask(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body cancelBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	task, err := h.deps.Commands.Cancel(r.Context(), principal, commands.CancelRequest{
		TaskID:     domain.TaskID(id),
		Reason:     body.Reason,
		RequestKey: requestKey(r, body.RequestKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

// resolveBody is the body of a resolve command.
type resolveBody struct {
	Decision   string `json:"decision"`
	RequestKey string `json:"request_key"`
}

// resolveTask answers POST /v1/tasks/{id}/resolve.
func (h *handler) resolveTask(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body resolveBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	task, err := h.deps.Commands.Resolve(r.Context(), principal, commands.ResolveRequest{
		TaskID:     domain.TaskID(id),
		Decision:   body.Decision,
		RequestKey: requestKey(r, body.RequestKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

// requeueBody is the body of a requeue command.
type requeueBody struct {
	AdditionalAttempts int    `json:"additional_attempts"`
	Reason             string `json:"reason"`
	RequestKey         string `json:"request_key"`
}

// requeueTask answers POST /v1/tasks/{id}/requeue.
func (h *handler) requeueTask(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body requeueBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	task, err := h.deps.Commands.Requeue(r.Context(), principal, commands.RequeueRequest{
		TaskID:             domain.TaskID(id),
		AdditionalAttempts: body.AdditionalAttempts,
		Reason:             body.Reason,
		RequestKey:         requestKey(r, body.RequestKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, task)
}

// reviewBody is the body of a review command.
type reviewBody struct {
	RunID              string        `json:"run_id"`
	TaskRevision       int64         `json:"task_revision"`
	HeadCommit         string        `json:"head_commit"`
	Decision           string        `json:"decision"`
	Summary            string        `json:"summary"`
	Findings           []findingBody `json:"findings"`
	ResolvedFindingIDs []string      `json:"resolved_finding_ids"`
	RequestKey         string        `json:"request_key"`
}

// findingBody is a finding of a review.
type findingBody struct {
	ID       string `json:"id"`
	Severity string `json:"severity"`
	Path     string `json:"path"`
	Line     int    `json:"line"`
	Body     string `json:"body"`
	Required bool   `json:"required"`
}

// reviewTask answers POST /v1/tasks/{id}/review. The body's
// task_revision is the content token checked by the reviewer
// (Run.task_revision / task content_revision), not the lifecycle
// revision; expected_revision semantics stay on PATCH/task_update.
func (h *handler) reviewTask(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body reviewBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}
	if strings.TrimSpace(body.RunID) == "" {
		writeError(w, errorf(domain.CodeInvalidRequest, "run_id is required"))
		return
	}

	findings := make([]domain.ReviewFinding, 0, len(body.Findings))
	for _, finding := range body.Findings {
		findingID := domain.NewReviewFindingID()
		if strings.TrimSpace(finding.ID) != "" {
			findingID = domain.ReviewFindingID(finding.ID)
		}
		findings = append(findings, domain.ReviewFinding{
			ID:       findingID,
			Severity: finding.Severity,
			Path:     finding.Path,
			Line:     finding.Line,
			Body:     finding.Body,
			Required: finding.Required,
		})
	}

	resolvedFindingIDs := make([]domain.ReviewFindingID, 0, len(body.ResolvedFindingIDs))
	for _, id := range body.ResolvedFindingIDs {
		resolvedFindingIDs = append(resolvedFindingIDs, domain.ReviewFindingID(id))
	}

	result, err := h.deps.Commands.Review(r.Context(), principal, commands.ReviewRequest{
		TaskID:       domain.TaskID(id),
		RunID:        domain.RunID(body.RunID),
		TaskRevision: body.TaskRevision,
		HeadCommit:   body.HeadCommit,
		Decision:     domain.ReviewDecision(body.Decision),
		Summary:      body.Summary,
		Findings:     findings,
		// ResolvedFindingIDs is validated in the command transaction
		// against the latest previous changes_requested review (FIND-014).
		ResolvedFindingIDs: resolvedFindingIDs,
		RequestKey:         requestKey(r, body.RequestKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// commentCreateBody is the body of a comment creation.
//
// author_id, id and created_at are deliberately absent: the decoder
// rejects unknown fields, so a spoofing attempt is invalid_request rather
// than silently ignored (SPEC §9.4 CMT-001).
type commentCreateBody struct {
	Body       string  `json:"body"`
	RunID      *string `json:"run_id"`
	ReviewID   *string `json:"review_id"`
	FindingID  *string `json:"finding_id"`
	RequestKey string  `json:"request_key"`
}

// createComment answers POST /v1/tasks/{id}/comments.
func (h *handler) createComment(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	if h.deps.Comments == nil {
		writeError(w, errorf(domain.CodeInternal, "the comments service is not configured"))
		return
	}
	var body commentCreateBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	request := comments.CreateRequest{
		TaskID:     domain.TaskID(id),
		Body:       body.Body,
		RequestKey: requestKey(r, body.RequestKey),
	}
	if body.RunID != nil {
		value := domain.RunID(*body.RunID)
		request.RunID = &value
	}
	if body.ReviewID != nil {
		value := domain.ReviewID(*body.ReviewID)
		request.ReviewID = &value
	}
	if body.FindingID != nil {
		value := domain.ReviewFindingID(*body.FindingID)
		request.FindingID = &value
	}

	comment, err := h.deps.Comments.Create(r.Context(), principal, request)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"comment": comment})
}

// listComments answers GET /v1/tasks/{id}/comments.
func (h *handler) listComments(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	if h.deps.Comments == nil {
		writeError(w, errorf(domain.CodeInternal, "the comments service is not configured"))
		return
	}

	limit := 0
	if r.URL.Query().Has("limit") {
		parsed, err := strconv.Atoi(strings.TrimSpace(r.URL.Query().Get("limit")))
		if err != nil || parsed < 1 || parsed > comments.MaxPageLimit {
			writeError(w, errorf(domain.CodeInvalidRequest,
				"limit must be an integer between 1 and %d", comments.MaxPageLimit))
			return
		}
		limit = parsed
	}

	page, err := h.deps.Comments.List(r.Context(), principal, domain.TaskID(id),
		strings.TrimSpace(r.URL.Query().Get("cursor")), limit)
	if err != nil {
		writeError(w, err)
		return
	}
	var next any
	if page.NextCursor != nil {
		next = page.NextCursor.String()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"comments":    page.Comments,
		"next_cursor": next,
	})
}

// claimBody is the body of a claim.
type claimBody struct {
	TaskID               string         `json:"task_id"`
	Workspace            *workspaceBody `json:"workspace"`
	ClientInstanceID     string         `json:"client_instance_id"`
	RequiredCapabilities []string       `json:"required_capabilities"`
	ExecutionPolicies    []string       `json:"execution_policies"`
	RequestKey           string         `json:"request_key"`
}

// workspaceBody is the workspace binding of a claim.
type workspaceBody struct {
	HostID           string `json:"host_id"`
	WorkspaceID      string `json:"workspace_id"`
	ClientInstanceID string `json:"client_instance_id"`
}

// claim answers POST /v1/claims.
func (h *handler) claim(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	var body claimBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	request := claim.Request{
		ClientInstanceID:     body.ClientInstanceID,
		RequiredCapabilities: capabilitySlice(body.RequiredCapabilities),
		ExecutionPolicies:    executionPolicySlice(body.ExecutionPolicies),
		RequestKey:           requestKey(r, body.RequestKey),
	}
	if strings.TrimSpace(body.TaskID) != "" {
		value := domain.TaskID(body.TaskID)
		request.TaskID = &value
	}
	if body.Workspace != nil {
		request.Workspace = &domain.WorkspaceBinding{
			HostID:           body.Workspace.HostID,
			WorkspaceID:      body.Workspace.WorkspaceID,
			ClientInstanceID: body.Workspace.ClientInstanceID,
		}
	}

	if request.TaskID != nil {
		result, err := h.deps.Claims.Claim(r.Context(), principal, request)
		if err != nil {
			writeError(w, err)
			return
		}
		writeJSON(w, http.StatusOK, result)
		return
	}

	result, err := h.deps.Claims.ClaimNext(r.Context(), principal, request)
	if err != nil {
		writeError(w, err)
		return
	}
	if !result.Claimed {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// runCommandBody is the common body of the run commands.
type runCommandBody struct {
	FencingToken int64  `json:"fencing_token"`
	LeaseSeconds int    `json:"lease_seconds,omitempty"`
	RequestKey   string `json:"request_key"`
}

// heartbeat answers POST /v1/runs/{id}/heartbeat.
func (h *handler) heartbeat(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body runCommandBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	result, err := h.deps.Runs.Heartbeat(r.Context(), principal, runs.HeartbeatRequest{
		RunID:        domain.RunID(id),
		FencingToken: domain.FencingToken(body.FencingToken),
		LeaseSeconds: body.LeaseSeconds,
		RequestKey:   requestKey(r, body.RequestKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// progressBody is the body of a progress event.
type progressBody struct {
	FencingToken  int64          `json:"fencing_token"`
	ClientEventID string         `json:"client_event_id"`
	Message       string         `json:"message"`
	Data          map[string]any `json:"data"`
	RenewLease    bool           `json:"renew_lease"`
	LeaseSeconds  int            `json:"lease_seconds"`
}

// progress answers POST /v1/runs/{id}/events.
func (h *handler) progress(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body progressBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	result, err := h.deps.Runs.Progress(r.Context(), principal, runs.ProgressRequest{
		RunID:         domain.RunID(id),
		FencingToken:  domain.FencingToken(body.FencingToken),
		ClientEventID: body.ClientEventID,
		Message:       body.Message,
		Data:          body.Data,
		RenewLease:    body.RenewLease,
		LeaseSeconds:  body.LeaseSeconds,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, result)
}

// completeBody is the body of a completion.
type completeBody struct {
	FencingToken int64       `json:"fencing_token"`
	Result       *resultBody `json:"result"`
	RequestKey   string      `json:"request_key"`
}

// resultBody is the result of a run.
type resultBody struct {
	Outcome   string         `json:"outcome"`
	Summary   string         `json:"summary"`
	Checks    []checkBody    `json:"checks"`
	Artifacts []artifactBody `json:"artifacts"`
	Git       *gitBody       `json:"git"`
}

// checkBody is a check of a result.
type checkBody struct {
	Name    string `json:"name"`
	Status  string `json:"status"`
	Details string `json:"details"`
}

// artifactBody is an artifact reference of a result.
type artifactBody struct {
	ArtifactID string `json:"artifact_id"`
	RunID      string `json:"run_id"`
	Name       string `json:"name"`
	MediaType  string `json:"media_type"`
	Size       int64  `json:"size"`
	SHA256     string `json:"sha256"`
}

// gitBody is the Git result of a run.
type gitBody struct {
	Kind             string            `json:"kind"`
	Delivery         string            `json:"delivery"`
	GitProfileID     string            `json:"git_profile_id"`
	BaseCommit       string            `json:"base_commit"`
	HeadCommit       string            `json:"head_commit"`
	ResultRef        string            `json:"result_ref"`
	TargetBranch     string            `json:"target_branch"`
	BundleArtifactID string            `json:"bundle_artifact_id"`
	InputResults     []inputResultBody `json:"input_results"`
	Checks           []string          `json:"checks"`
	Verification     string            `json:"verification"`
}

// inputResultBody is a Git input of a result.
type inputResultBody struct {
	RunID      string `json:"run_id"`
	HeadCommit string `json:"head_commit"`
}

// complete answers POST /v1/runs/{id}/complete.
func (h *handler) complete(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body completeBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	request := runs.CompleteRequest{
		RunID:        domain.RunID(id),
		FencingToken: domain.FencingToken(body.FencingToken),
		RequestKey:   requestKey(r, body.RequestKey),
	}
	if body.Result != nil {
		request.Result = body.Result.toDomain()
	}

	result, err := h.deps.Runs.Complete(r.Context(), principal, request)
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// toDomain converts the result of a request.
func (b *resultBody) toDomain() domain.RunResult {
	result := domain.RunResult{
		Outcome: b.Outcome,
		Summary: b.Summary,
	}
	for _, check := range b.Checks {
		result.Checks = append(result.Checks, domain.Check{
			Name: check.Name, Status: check.Status, Details: check.Details,
		})
	}
	for _, artifact := range b.Artifacts {
		result.Artifacts = append(result.Artifacts, domain.ArtifactRef{
			ArtifactID: domain.ArtifactID(artifact.ArtifactID),
			RunID:      domain.RunID(artifact.RunID),
			Name:       artifact.Name,
			MediaType:  artifact.MediaType,
			Size:       artifact.Size,
			SHA256:     artifact.SHA256,
		})
	}
	if b.Git != nil {
		git := &domain.GitResult{
			Kind:         b.Git.Kind,
			Delivery:     b.Git.Delivery,
			GitProfileID: domain.GitProfileID(b.Git.GitProfileID),
			BaseCommit:   b.Git.BaseCommit,
			HeadCommit:   b.Git.HeadCommit,
			ResultRef:    b.Git.ResultRef,
			TargetBranch: b.Git.TargetBranch,
			Checks:       b.Git.Checks,
			Verification: domain.VerificationLevel(b.Git.Verification),
		}
		if b.Git.BundleArtifactID != "" {
			value := domain.ArtifactID(b.Git.BundleArtifactID)
			git.BundleArtifactID = &value
		}
		for _, input := range b.Git.InputResults {
			git.InputResults = append(git.InputResults, domain.GitInputResult{
				RunID:      domain.RunID(input.RunID),
				HeadCommit: input.HeadCommit,
			})
		}
		result.Git = git
	}
	return result
}

// failBody is the body of a failure.
type failBody struct {
	FencingToken int64         `json:"fencing_token"`
	Error        errorBody     `json:"error"`
	Salvaged     *salvagedBody `json:"salvaged"`
	RequestKey   string        `json:"request_key"`
}

// salvagedBody is the Git work of a failed run that the runner published.
//
// The block is optional and backward compatible: a client without it reports
// a plain failure (SPEC §26 GIT-011).
type salvagedBody struct {
	BaseCommit       string `json:"base_commit"`
	HeadCommit       string `json:"head_commit"`
	ResultRef        string `json:"result_ref"`
	Delivery         string `json:"delivery"`
	BundleArtifactID string `json:"bundle_artifact_id"`
}

// errorBody is the error of a failure.
type errorBody struct {
	Code      string `json:"code"`
	Message   string `json:"message"`
	Retryable bool   `json:"retryable"`
}

// fail answers POST /v1/runs/{id}/fail.
func (h *handler) fail(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body failBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	var salvaged *domain.RunSalvaged
	if body.Salvaged != nil {
		candidate := &domain.RunSalvaged{
			BaseCommit: body.Salvaged.BaseCommit,
			HeadCommit: body.Salvaged.HeadCommit,
			ResultRef:  body.Salvaged.ResultRef,
			Delivery:   body.Salvaged.Delivery,
		}
		if body.Salvaged.BundleArtifactID != "" {
			id := domain.ArtifactID(body.Salvaged.BundleArtifactID)
			candidate.BundleArtifactID = &id
		}
		// An empty block is not a salvage: it must not become a filled
		// run field (SPEC §26 GIT-011).
		if !candidate.Empty() {
			salvaged = candidate
		}
	}

	result, err := h.deps.Runs.Fail(r.Context(), principal, runs.FailRequest{
		RunID:        domain.RunID(id),
		FencingToken: domain.FencingToken(body.FencingToken),
		Error: domain.RunError{
			Code:      body.Error.Code,
			Message:   body.Error.Message,
			Retryable: body.Error.Retryable,
		},
		Salvaged:   salvaged,
		RequestKey: requestKey(r, body.RequestKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// blockBody is the body of a block command.
type blockBody struct {
	FencingToken int64  `json:"fencing_token"`
	Reason       string `json:"reason"`
	RequestKey   string `json:"request_key"`
}

// block answers POST /v1/runs/{id}/block.
func (h *handler) block(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body blockBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	result, err := h.deps.Runs.Block(r.Context(), principal, runs.BlockRequest{
		RunID:        domain.RunID(id),
		FencingToken: domain.FencingToken(body.FencingToken),
		Reason:       body.Reason,
		RequestKey:   requestKey(r, body.RequestKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// release answers POST /v1/runs/{id}/release.
func (h *handler) release(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}
	var body blockBody
	if err := decodeJSONLimit(r, &body, h.maxBodyBytes); err != nil {
		writeError(w, err)
		return
	}

	result, err := h.deps.Runs.Release(r.Context(), principal, runs.ReleaseRequest{
		RunID:        domain.RunID(id),
		FencingToken: domain.FencingToken(body.FencingToken),
		Reason:       body.Reason,
		RequestKey:   requestKey(r, body.RequestKey),
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

// gitHandoff answers GET /v1/runs/{id}/git-handoff.
func (h *handler) gitHandoff(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}

	handoff, err := h.deps.Runs.GitHandoff(r.Context(), principal, domain.RunID(id))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, handoff)
}

// uploadArtifact answers POST /v1/runs/{id}/artifacts.
func (h *handler) uploadArtifact(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}

	// The request key is mandatory for an artifact upload: the operation is
	// one-shot, so a retry is recognized by its key instead of creating a
	// second artifact (SPEC §19 IDEM-001, §25 ART-001).
	key := requestKey(r, "")
	if key == "" {
		writeError(w, errorf(domain.CodeInvalidRequest,
			"the header X-Request-Key is required"))
		return
	}
	// The transport repeats the service limit early, before the body is
	// read, and uses the very same value and wording: a key that is too long
	// is rejected here instead of being uploaded and rejected by the service
	// (artifacts.MaxRequestKeyBytes).
	if len(key) > artifacts.MaxRequestKeyBytes {
		writeError(w, domain.NewError(domain.CodeInvalidRequest,
			"the request key must not exceed %d bytes", artifacts.MaxRequestKeyBytes).
			WithDetail("limit", artifacts.MaxRequestKeyBytes))
		return
	}

	// The upload body is bounded by the transport limit of an artifact
	// upload: a bigger body is rejected before it is read.
	if h.deps.Limits.MaxArtifactRequestBytes > 0 && r.Body != nil {
		r.Body = http.MaxBytesReader(w, r.Body, h.deps.Limits.MaxArtifactRequestBytes)
	}

	contentType := r.Header.Get("Content-Type")
	mediaType, params, err := mime.ParseMediaType(contentType)
	if err != nil || !strings.HasPrefix(mediaType, "multipart/") {
		writeError(w, errorf(domain.CodeInvalidRequest,
			"the artifact must be sent as a multipart upload"))
		return
	}

	reader := multipartReader(r, params["boundary"])
	if reader == nil {
		writeError(w, errorf(domain.CodeInvalidRequest, "the multipart boundary is missing"))
		return
	}

	limit := h.deps.Limits.MaxArtifactBytes
	if limit <= 0 {
		limit = artifacts.DefaultLimits().MaxArtifactBytes
	}

	var (
		content    []byte
		fileName   string
		fileType   string
		sha256     string
		fenceToken int64
	)
	for {
		part, err := reader.NextPart()
		if err == io.EOF {
			break
		}
		if err != nil {
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				writeError(w, errorf(domain.CodeInvalidRequest,
					"the artifact upload exceeds the limit of %d bytes",
					h.deps.Limits.MaxArtifactRequestBytes))
				return
			}
			writeError(w, errorf(domain.CodeInvalidRequest, "the multipart body is invalid"))
			return
		}
		switch part.FormName() {
		case "file":
			// The content is read here: a part of a multipart body cannot
			// be read after the reader moved to the next part.
			read, err := io.ReadAll(io.LimitReader(part, limit+1))
			if err != nil {
				var maxErr *http.MaxBytesError
				if errors.As(err, &maxErr) {
					writeError(w, errorf(domain.CodeInvalidRequest,
						"the artifact upload exceeds the limit of %d bytes",
						h.deps.Limits.MaxArtifactRequestBytes))
					return
				}
				writeError(w, errorf(domain.CodeInvalidRequest, "the file part is invalid"))
				return
			}
			if int64(len(read)) > limit {
				writeError(w, errorf(domain.CodeInvalidRequest,
					"the artifact exceeds the limit of %d bytes", limit))
				return
			}
			content = read
			fileName = part.FileName()
			fileType = part.Header.Get("Content-Type")
		case "name":
			value, _ := io.ReadAll(io.LimitReader(part, 4096))
			fileName = strings.TrimSpace(string(value))
		case "media_type":
			value, _ := io.ReadAll(io.LimitReader(part, 4096))
			fileType = strings.TrimSpace(string(value))
		case "sha256":
			value, _ := io.ReadAll(io.LimitReader(part, 4096))
			sha256 = strings.TrimSpace(string(value))
		case "fencing_token":
			value, _ := io.ReadAll(io.LimitReader(part, 4096))
			parsed, _ := strconv.ParseInt(strings.TrimSpace(string(value)), 10, 64)
			fenceToken = parsed
		}
	}
	if content == nil {
		writeError(w, errorf(domain.CodeInvalidRequest, "the file part is required"))
		return
	}

	artifact, err := h.deps.Artifacts.Create(r.Context(), principal, artifacts.CreateRequest{
		RunID:        domain.RunID(id),
		FencingToken: domain.FencingToken(fenceToken),
		Name:         fileName,
		MediaType:    fileType,
		Content:      bytes.NewReader(content),
		RequestKey:   key,
	})
	if err != nil {
		writeError(w, err)
		return
	}

	finalized, err := h.deps.Artifacts.Finalize(r.Context(), principal, artifacts.FinalizeRequest{
		ArtifactID: artifact.ID,
		SHA256:     sha256,
		// The request key ties the finalization to the same one-shot
		// operation. An idempotent finalization of an already finalized
		// artifact uses it to check that the key belongs to the
		// idempotency record of this artifact and fails with forbidden
		// otherwise.
		RequestKey: key,
	})
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, finalized)
}

// getArtifact answers GET /v1/artifacts/{id}.
func (h *handler) getArtifact(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}

	artifact, err := h.deps.Artifacts.Metadata(r.Context(), principal, domain.ArtifactID(id))
	if err != nil {
		writeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, artifact)
}

// downloadArtifact answers GET /v1/artifacts/{id}/content.
func (h *handler) downloadArtifact(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	id, err := pathID(r, "id")
	if err != nil {
		writeError(w, err)
		return
	}

	artifact, content, err := h.deps.Artifacts.Get(r.Context(), principal, domain.ArtifactID(id))
	if err != nil {
		writeError(w, err)
		return
	}
	defer func() { _ = content.Close() }()

	w.Header().Set("Content-Type", artifact.MediaType)
	w.Header().Set("Content-Length", strconv.FormatInt(artifact.Size, 10))
	w.Header().Set("X-Artifact-SHA256", artifact.SHA256)
	w.WriteHeader(http.StatusOK)
	if _, err := io.Copy(w, content); err != nil {
		return
	}
}

// listEvents answers GET /v1/events.
func (h *handler) listEvents(w http.ResponseWriter, r *http.Request, principal *auth.Principal) {
	filter := eventstore.Filter{
		After: postgres.EventCursor(queryInt64(r, "after", 0)),
		Limit: queryInt(r, "limit", 0),
	}
	if task := strings.TrimSpace(r.URL.Query().Get("task_id")); task != "" {
		value := domain.TaskID(task)
		filter.TaskID = &value
	}
	if run := strings.TrimSpace(r.URL.Query().Get("run_id")); run != "" {
		value := domain.RunID(run)
		filter.RunID = &value
	}

	events, err := h.deps.Runs.Events(r.Context(), principal, filter)
	if err != nil {
		writeError(w, err)
		return
	}

	var next int64
	if len(events) > 0 {
		next = int64(events[len(events)-1].Cursor)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"events":      events,
		"next_cursor": next,
	})
}

// multipartReader returns a reader of a multipart body.
func multipartReader(r *http.Request, boundary string) *multipart.Reader {
	if strings.TrimSpace(boundary) == "" {
		return nil
	}
	return multipart.NewReader(r.Body, boundary)
}

// parseTime parses a timestamp of a request.
func parseTime(value string) (time.Time, error) {
	parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(value))
	if err != nil {
		return time.Time{}, domain.NewError(domain.CodeInvalidRequest,
			"the timestamp %q is invalid", value)
	}
	return parsed.UTC(), nil
}

// ensure the context import stays used by the helpers of the package.
var _ = context.Background
var _ = json.Marshal

// RequestBodies returns the fields of the request body of every operation.
//
// The contract test compares the fields with the OpenAPI document, so a
// documented field that the server does not accept cannot slip through.
func RequestBodies() map[string][]string {
	bodies := map[string]any{
		"POST /v1/tasks":                     taskCreateBody{},
		"POST /v1/tasks/{id}/subtasks":       taskCreateBody{},
		"PATCH /v1/tasks/{id}":               taskUpdateBody{},
		"POST /v1/tasks/{id}/dependencies":   dependencyBody{},
		"DELETE /v1/tasks/{id}/dependencies": dependencyBody{},
		"POST /v1/tasks/{id}/cancel":         cancelBody{},
		"POST /v1/tasks/{id}/resolve":        resolveBody{},
		"POST /v1/tasks/{id}/requeue":        requeueBody{},
		"POST /v1/tasks/{id}/review":         reviewBody{},
		"POST /v1/tasks/{id}/comments":       commentCreateBody{},
		"POST /v1/claims":                    claimBody{},
		"POST /v1/runs/{id}/heartbeat":       runCommandBody{},
		"POST /v1/runs/{id}/events":          progressBody{},
		"POST /v1/runs/{id}/complete":        completeBody{},
		"POST /v1/runs/{id}/fail":            failBody{},
		"POST /v1/runs/{id}/block":           blockBody{},
		"POST /v1/runs/{id}/release":         blockBody{},
	}

	fields := make(map[string][]string, len(bodies))
	for operation, body := range bodies {
		fields[operation] = jsonFields(body)
	}
	return fields
}

// jsonFields returns the JSON names of the fields of a structure.
func jsonFields(value any) []string {
	reflected := reflect.TypeOf(value)
	names := make([]string, 0, reflected.NumField())
	for i := 0; i < reflected.NumField(); i++ {
		field := reflected.Field(i)
		tag := field.Tag.Get("json")
		name := strings.Split(tag, ",")[0]
		if name == "" || name == "-" {
			continue
		}
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
