//go:build integration

package mcpserver_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"sync"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// Concurrent artifact_put calls with one request key and one payload create
// exactly one artifact, one stored file and the events of a single upload;
// every call gets the same response (SPEC IDEM-002, ACC-023).
func TestArtifactPutConcurrentReplaysCreateOneArtifact(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "concurrent artifact replay", "claim-1")
	content := []byte("the report")

	const workers = 8
	var wg sync.WaitGroup
	responses := make([]string, workers)
	errs := make([]error, workers)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			result, err := f.session.CallTool(context.Background(), &mcp.CallToolParams{
				Name:      "artifact_put",
				Arguments: artifactPutArgs(run.ID, "artifact-1", "report.txt", content),
			})
			if err != nil {
				errs[i] = err
				return
			}
			if result.IsError {
				errs[i] = errors.New(textOf(result))
				return
			}
			responses[i] = textOf(result)
		}(i)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("artifact_put %d: %v", i, err)
		}
		if responses[i] != responses[0] {
			t.Fatalf("call %d returned another response:\nwant: %s\ngot: %s",
				i, responses[0], responses[i])
		}
	}

	var artifact domain.Artifact
	if err := json.Unmarshal([]byte(responses[0]), &artifact); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", artifact.State)
	}

	if count := f.countArtifacts(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
	if count := f.countArtifactEvents(t, task.ID); count != 2 {
		t.Fatalf("artifact events = %d, want 2 (staged and finalized)", count)
	}
	if count := f.countStoredFiles(t); count != 1 {
		t.Fatalf("stored files = %d, want 1", count)
	}
}

// The artifact replay survives a restart of the MCP server: a rebuilt server
// and a new client session over the same database and the same artifact
// storage return the same artifact and read its content (SPEC IDEM-002,
// ACC-023).
func TestArtifactPutReplaySurvivesARestart(t *testing.T) {
	f := newFixture(t)
	task, run := f.claimedRun(t, "artifact replay after a restart", "claim-1")
	content := []byte("the report")

	first := f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))

	var artifact domain.Artifact
	if err := json.Unmarshal([]byte(first), &artifact); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	if artifact.State != domain.ArtifactStateFinalized {
		t.Fatalf("state = %q, want finalized", artifact.State)
	}

	// A restarted server keeps the pool and the storage root but builds new
	// services, a new handler and a new client session.
	f.start(t)

	replay := f.callOK(t, "artifact_put", artifactPutArgs(run.ID, "artifact-1", "report.txt", content))
	if replay != first {
		t.Fatalf("the replay returned another response:\nfirst:  %s\nreplay: %s", first, replay)
	}

	var replayed domain.Artifact
	if err := json.Unmarshal([]byte(replay), &replayed); err != nil {
		t.Fatalf("decode replayed artifact: %v", err)
	}
	if replayed.ID != artifact.ID {
		t.Fatalf("artifact = %s, want the stored %s", replayed.ID, artifact.ID)
	}

	if count := f.countArtifacts(t, run.ID); count != 1 {
		t.Fatalf("artifacts = %d, want 1", count)
	}
	if count := f.countArtifactEvents(t, task.ID); count != 2 {
		t.Fatalf("artifact events = %d, want 2 (staged and finalized)", count)
	}
	if count := f.countStoredFiles(t); count != 1 {
		t.Fatalf("stored files = %d, want 1", count)
	}

	var downloaded struct {
		Artifact domain.Artifact `json:"artifact"`
		Content  string          `json:"content"`
	}
	if err := json.Unmarshal([]byte(f.callOK(t, "artifact_get", map[string]any{
		"artifact_id": string(artifact.ID),
	})), &downloaded); err != nil {
		t.Fatalf("decode artifact: %v", err)
	}
	decoded, err := base64.StdEncoding.DecodeString(downloaded.Content)
	if err != nil {
		t.Fatalf("decode content: %v", err)
	}
	if string(decoded) != string(content) {
		t.Fatalf("content = %q, want %q", decoded, content)
	}
	if downloaded.Artifact.SHA256 != sha256Hex(content) {
		t.Fatalf("sha256 = %q, want %q", downloaded.Artifact.SHA256, sha256Hex(content))
	}
}
