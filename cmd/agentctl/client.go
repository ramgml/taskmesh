// client.go is the authenticated REST client. It knows only the documented
// OpenAPI contract (api/openapi.yaml): bearer auth, X-Request-Key headers,
// JSON bodies and a stable server error envelope. It never logs requests and
// never follows a redirect with the bearer token attached.
package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
)

// maxResponseBytes bounds a JSON response body held in memory.
const maxResponseBytes = 16 << 20 // 16 MiB

// Environment variables of the agentctl profile (coordinator decision 1).
// There is deliberately no fallback to TASKMESH_MCP_URL: an MCP endpoint is
// not a REST origin and silently reusing it would hide misconfiguration.
const (
	envURL       = "TASKMESH_AGENTCTL_URL"
	envToken     = "TASKMESH_AGENTCTL_TOKEN"
	envTokenFile = "TASKMESH_AGENTCTL_TOKEN_FILE"
)

// restClient calls the TaskMesh REST API. httpClient is injectable so tests
// can use an httptest server or a custom RoundTripper; command handlers
// never touch http.DefaultClient directly (proposal §6).
type restClient struct {
	base       string // origin plus the /v1 prefix, no trailing slash
	token      string
	httpClient *http.Client
}

// normalizeBaseURL turns a user supplied URL into the REST base. A URL
// without a /v1 suffix is an origin and /v1 is appended; a URL already
// ending in /v1 is kept. An /mcp endpoint is rejected (proposal §3).
func normalizeBaseURL(raw string) (string, *cliError) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", configError("missing_url",
			"REST URL is required: pass --url or set %s", envURL)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return "", configError("invalid_url", "invalid REST URL %q: %v", raw, err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return "", configError("invalid_url", "REST URL must use http or https: %q", raw)
	}
	if u.Host == "" {
		return "", configError("invalid_url", "REST URL has no host: %q", raw)
	}
	if u.User != nil {
		return "", configError("invalid_url",
			"REST URL must not contain userinfo; use a bearer token from %s or --token-file", envToken)
	}
	if u.RawQuery != "" || u.Fragment != "" {
		return "", configError("invalid_url", "REST URL must not contain a query or fragment: %q", raw)
	}
	path := strings.TrimSuffix(u.Path, "/")
	if path == "/mcp" || strings.HasSuffix(path, "/mcp") {
		return "", configError("invalid_url",
			"REST URL %q points at an MCP endpoint; agentctl expects the REST origin", raw)
	}
	if !strings.HasSuffix(path, "/v1") {
		path += "/v1"
	}
	u.Path = path
	u.RawPath = ""
	return strings.TrimSuffix(u.String(), "/"), nil
}

// resolveToken loads the bearer token from exactly one source. A token
// value (env) together with a token file (flag or env) is a local
// configuration error (exit 2), never a silent choice (proposal §3).
func resolveToken(flagTokenFile string, getenv func(string) string) (string, *cliError) {
	tokenValue := strings.TrimSpace(getenv(envToken))
	filePath := strings.TrimSpace(flagTokenFile)
	if filePath == "" {
		filePath = strings.TrimSpace(getenv(envTokenFile))
	}
	if tokenValue != "" && filePath != "" {
		return "", configError("token_source_conflict",
			"both %s and a token file (%s) are set; configure exactly one token source", envToken, envTokenFile)
	}
	if filePath != "" {
		if filePath == "-" {
			return "", configError("invalid_token_file",
				"stdin (\"-\") is not supported as a token file in the MVP; use a regular file")
		}
		data, err := os.ReadFile(filePath)
		if err != nil {
			return "", configError("token_file_unreadable",
				"cannot read token file %s: %v", filePath, err)
		}
		tokenValue = strings.TrimSpace(string(data))
	}
	if tokenValue == "" {
		return "", configError("missing_token",
			"bearer token is required: set %s or pass --token-file", envToken)
	}
	return tokenValue, nil
}

// newRESTClient builds the client with redirect refusal: a redirect is a
// protocol error for this CLI, so a bearer token is never forwarded to a
// different host (proposal §3).
func newRESTClient(base, token string, hc *http.Client) *restClient {
	if hc == nil {
		hc = &http.Client{
			CheckRedirect: func(req *http.Request, via []*http.Request) error {
				return http.ErrUseLastResponse
			},
		}
	}
	return &restClient{base: base, token: token, httpClient: hc}
}

// serverErrorEnvelope is the documented Error schema.
type serverErrorEnvelope struct {
	Code    string          `json:"code"`
	Message string          `json:"message"`
	Details json.RawMessage `json:"details"`
}

// doJSON performs a JSON request and returns the raw response body. A nil
// body with status 204 and allowNoContent returns (nil, 204, nil).
func (c *restClient) doJSON(ctx context.Context, method, path string, query url.Values,
	body any, requestKey string, allowNoContent bool) ([]byte, int, *cliError) {
	var reader io.Reader
	if body != nil {
		data, err := json.Marshal(body)
		if err != nil {
			return nil, 0, configError("invalid_flag", "cannot encode request body: %v", err)
		}
		reader = bytes.NewReader(data)
	}
	resp, cerr := c.doRaw(ctx, method, path, query, "", reader, requestKey)
	if cerr != nil {
		return nil, 0, cerr
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode == http.StatusNoContent && allowNoContent {
		return nil, resp.StatusCode, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, resp.StatusCode, c.parseErrorResponse(resp, requestKey)
	}
	raw, cerr := c.readJSONResponse(resp)
	if cerr != nil {
		if cerr.HTTPStatus == 0 {
			cerr.HTTPStatus = resp.StatusCode
		}
		return nil, resp.StatusCode, cerr
	}
	return raw, resp.StatusCode, nil
}

// doRaw sends one request and returns the response. The caller owns the
// response body. requestKey, when non-empty, is sent as X-Request-Key; the
// progress endpoint passes an empty key because its contract uses
// client_event_id instead (proposal §4).
func (c *restClient) doRaw(ctx context.Context, method, path string, query url.Values,
	contentType string, body io.Reader, requestKey string) (*http.Response, *cliError) {
	endpoint := c.base + path
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	var reqBody io.Reader
	if body != nil {
		reqBody = body
	}
	req, err := http.NewRequestWithContext(ctx, method, endpoint, reqBody)
	if err != nil {
		return nil, protocolError("invalid_request", "cannot build request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Accept", "application/json")
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	if requestKey != "" {
		req.Header.Set("X-Request-Key", requestKey)
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, transportError(requestKey, "request to %s failed: %v", endpoint, err)
	}
	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		_ = resp.Body.Close()
		return nil, protocolError("unexpected_redirect",
			"server answered HTTP %d redirect; agentctl does not follow redirects with a bearer token",
			resp.StatusCode)
	}
	return resp, nil
}

// readJSONResponse validates and reads a successful JSON response.
func (c *restClient) readJSONResponse(resp *http.Response) ([]byte, *cliError) {
	raw, err := readLimited(resp.Body, maxResponseBytes)
	if err != nil {
		return nil, protocolError("invalid_json_response", "cannot read response body: %v", err)
	}
	ct := strings.ToLower(resp.Header.Get("Content-Type"))
	if !strings.Contains(ct, "application/json") {
		return nil, protocolError("invalid_json_response",
			"expected an application/json response, got %q", resp.Header.Get("Content-Type"))
	}
	trimmed := bytes.TrimSpace(raw)
	if !json.Valid(trimmed) {
		return nil, protocolError("invalid_json_response", "response body is not valid JSON")
	}
	return trimmed, nil
}

// parseErrorResponse classifies a non-2xx response. A structured domain
// envelope on a 4xx keeps the server code verbatim and exits 5 (including
// 401/403 and 429 rate_limited); a 5xx exits 6 with or without an envelope;
// a malformed 4xx body is a protocol error (exit 4).
func (c *restClient) parseErrorResponse(resp *http.Response, requestKey string) *cliError {
	raw, rerr := readLimited(resp.Body, maxResponseBytes)
	if rerr != nil {
		if resp.StatusCode >= 500 {
			return serverError("server_error", "HTTP %d: cannot read error body: %v", resp.StatusCode, rerr)
		}
		return protocolError("invalid_json_response", "HTTP %d: cannot read error body: %v", resp.StatusCode, rerr)
	}
	var env serverErrorEnvelope
	parsed := json.Unmarshal(raw, &env) == nil && env.Code != ""
	status := resp.StatusCode
	if parsed {
		if status < 500 {
			ce := domainError(env.Code, env.Message, env.Details, status)
			return ce
		}
		ce := serverError(env.Code, "%s", env.Message)
		ce.HTTPStatus = status
		ce.Details = env.Details
		return ce
	}
	message := strings.TrimSpace(string(raw))
	if len(message) > 200 {
		message = message[:200]
	}
	if status >= 500 {
		ce := serverError("server_error", "HTTP %d: %s", status, messageOr(message, "server failure"))
		ce.HTTPStatus = status
		return ce
	}
	ce := protocolError("invalid_json_response",
		"HTTP %d: error response is not a structured Error: %s", status, messageOr(message, "empty body"))
	ce.HTTPStatus = status
	return ce
}

func messageOr(s, fallback string) string {
	if s == "" {
		return fallback
	}
	return s
}

func readLimited(r io.Reader, limit int64) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, limit+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("response body exceeds %d bytes", limit)
	}
	return data, nil
}

// downloadResult summarizes a streamed artifact download.
type downloadResult struct {
	Size           int64
	SHA256         string // computed over the streamed content
	ExpectedSHA256 string // X-Artifact-SHA256 header, if present
	ContentLength  int64  // Content-Length header, -1 when absent
}

// doDownload GETs artifact content and streams it into w while hashing.
// A non-200 response is parsed as a domain/server error before any byte is
// written to w only when the status is known upfront; w must be a sink the
// caller can discard on error (a temp file or stdout).
func (c *restClient) doDownload(ctx context.Context, path string, w io.Writer) (downloadResult, *cliError) {
	var res downloadResult
	res.ContentLength = -1
	resp, cerr := c.doRaw(ctx, http.MethodGet, path, nil, "", nil, "")
	if cerr != nil {
		return res, cerr
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return res, c.parseErrorResponse(resp, "")
	}
	if resp.ContentLength >= 0 {
		res.ContentLength = resp.ContentLength
	}
	res.ExpectedSHA256 = strings.ToLower(strings.TrimSpace(resp.Header.Get("X-Artifact-SHA256")))

	h := sha256.New()
	written, err := io.Copy(io.MultiWriter(w, h), resp.Body)
	res.Size = written
	res.SHA256 = hex.EncodeToString(h.Sum(nil))
	if err != nil {
		return res, transportError("", "download interrupted after %d bytes: %v", written, err)
	}
	if res.ContentLength >= 0 && written != res.ContentLength {
		return res, protocolError("content_length_mismatch",
			"downloaded %d bytes but Content-Length is %d", written, res.ContentLength)
	}
	if res.ExpectedSHA256 != "" && !strings.EqualFold(res.ExpectedSHA256, res.SHA256) {
		return res, protocolError("checksum_mismatch",
			"downloaded content sha256 %s does not match X-Artifact-SHA256 %s",
			res.SHA256, res.ExpectedSHA256)
	}
	return res, nil
}
