package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/config"
	"github.com/taskmesh/taskmesh/internal/domain"
)

// identityStore resolves a token hash to a fixed identity.
type identityStore map[string]domain.Agent

// IdentityByTokenHash implements auth.IdentityStore.
func (s identityStore) IdentityByTokenHash(_ context.Context, hash string) (domain.Agent, error) {
	agent, ok := s[hash]
	if !ok {
		return domain.Agent{}, domain.NewError(domain.CodeForbidden, "unknown token")
	}
	return agent, nil
}

// limiterAPI is a server wired by the real composition root with fake
// identities and no domain services.
type limiterAPI struct {
	server *httptest.Server
	agentA string
	agentB string
}

// newLimiterAPI builds the REST and MCP handlers with one shared limiter.
//
// The tests never reach the domain services: a malformed REST body and a tool
// call without arguments both fail after the rate limit check, so the budget
// can be observed without a database.
func newLimiterAPI(t *testing.T, rate, burst int) *limiterAPI {
	t.Helper()

	rawA, hashA, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	rawB, hashB, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}

	store := identityStore{
		hashA: {ID: "agent-a", ProjectID: "project-a", Name: "agent-a"},
		hashB: {ID: "agent-b", ProjectID: "project-a", Name: "agent-b"},
	}

	cfg := config.Config{Limits: config.LimitsConfig{
		MaxRequestBytes:    1 << 20,
		RateLimitPerMinute: rate,
		RateBurst:          burst,
	}}

	rest, mcpProfile := newHandlers(cfg, sharedDeps{
		auth:   &auth.Authenticator{Store: store},
		health: app.NewHealthHandler(nil, 0, "test"),
	})

	server := httptest.NewServer(apiMux(rest, mcpProfile))
	t.Cleanup(server.Close)

	return &limiterAPI{server: server, agentA: rawA, agentB: rawB}
}

// restAttempt sends an authenticated REST request with a malformed body.
//
// The request is authenticated and passes the rate limit, then fails the body
// decoding, so the returned status is the outcome of the limiter: 400 for an
// allowed request and 429 for a rejected one.
func (a *limiterAPI) restAttempt(t *testing.T, token string) int {
	t.Helper()

	request, err := http.NewRequest(http.MethodPost, a.server.URL+"/v1/tasks", strings.NewReader("{"))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")

	response, err := a.server.Client().Do(request)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	return response.StatusCode
}

// mcpAttempt calls the task_get tool without arguments.
//
// The call passes the transport and fails the argument check, so the returned
// code is "rate_limited" when the limiter rejected the call and
// "invalid_request" when it was allowed.
func (a *limiterAPI) mcpAttempt(t *testing.T, token string) string {
	t.Helper()

	transport := &mcp.StreamableClientTransport{
		Endpoint:   a.server.URL + "/mcp",
		HTTPClient: &http.Client{Transport: bearerTransport{token: token}},
	}
	client := mcp.NewClient(&mcp.Implementation{Name: "test", Version: "1.0.0"}, nil)
	session, err := client.Connect(context.Background(), transport, nil)
	if err != nil {
		t.Fatalf("Connect: %v", err)
	}
	defer func() { _ = session.Close() }()

	result, err := session.CallTool(context.Background(), &mcp.CallToolParams{
		Name:      "task_get",
		Arguments: map[string]any{},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if !result.IsError {
		t.Fatal("the tool call must fail after the rate limit check")
	}
	return toolErrorCode(t, result)
}

// bearerTransport adds the bearer token to every request.
type bearerTransport struct {
	token string
}

// RoundTrip implements http.RoundTripper.
func (t bearerTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	request = request.Clone(request.Context())
	request.Header.Set("Authorization", "Bearer "+t.token)
	return http.DefaultTransport.RoundTrip(request)
}

// toolErrorCode returns the stable error code of a failed tool call.
func toolErrorCode(t *testing.T, result *mcp.CallToolResult) string {
	t.Helper()

	if len(result.Content) == 0 {
		t.Fatal("the tool error has no content")
	}
	text, ok := result.Content[0].(*mcp.TextContent)
	if !ok {
		t.Fatalf("the tool error content is %T, want text", result.Content[0])
	}
	var payload struct {
		Code string `json:"code"`
	}
	if err := json.Unmarshal([]byte(text.Text), &payload); err != nil {
		t.Fatalf("Unmarshal: %v: %s", err, text.Text)
	}
	return payload.Code
}

// TestRateLimitBudgetIsSharedFromRESTToMCP proves that a REST request and an
// MCP tool call of the same identity spend one budget.
func TestRateLimitBudgetIsSharedFromRESTToMCP(t *testing.T) {
	api := newLimiterAPI(t, 1, 1)

	if status := api.restAttempt(t, api.agentA); status != http.StatusBadRequest {
		t.Fatalf("the first REST request must pass the limiter: status = %d", status)
	}

	code := api.mcpAttempt(t, api.agentA)
	if code != string(domain.CodeRateLimited) {
		t.Fatalf("the MCP call must spend the budget of the REST request: code = %q, want %q",
			code, domain.CodeRateLimited)
	}
}

// TestRateLimitBudgetIsSharedFromMCPToREST proves the shared budget in the
// other direction: an MCP tool call consumes the token of a later REST request.
func TestRateLimitBudgetIsSharedFromMCPToREST(t *testing.T) {
	api := newLimiterAPI(t, 1, 1)

	code := api.mcpAttempt(t, api.agentA)
	if code != string(domain.CodeInvalidRequest) {
		t.Fatalf("the first MCP call must pass the limiter: code = %q, want %q",
			code, domain.CodeInvalidRequest)
	}

	if status := api.restAttempt(t, api.agentA); status != http.StatusTooManyRequests {
		t.Fatalf("the REST request must be rejected after the MCP call: status = %d, want %d",
			status, http.StatusTooManyRequests)
	}
}

// TestRateLimitBudgetIsPerIdentity proves that the shared limiter still keeps
// different identities isolated.
func TestRateLimitBudgetIsPerIdentity(t *testing.T) {
	api := newLimiterAPI(t, 1, 1)

	if status := api.restAttempt(t, api.agentA); status != http.StatusBadRequest {
		t.Fatalf("the first request of the identity must pass: status = %d", status)
	}
	if status := api.restAttempt(t, api.agentA); status != http.StatusTooManyRequests {
		t.Fatalf("the second request of the identity must be rejected: status = %d", status)
	}
	if status := api.restAttempt(t, api.agentB); status != http.StatusBadRequest {
		t.Fatalf("the request of another identity must pass: status = %d", status)
	}
}
