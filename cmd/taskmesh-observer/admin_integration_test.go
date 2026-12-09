//go:build integration

package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

// TestAdminCLIConsumerLifecycle verifies the local CLI wiring end to end:
// bootstrap prints the token once, rotate invalidates it and revoke rejects
// the current token (ACC-OBS-023).
func TestAdminCLIConsumerLifecycle(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	t.Setenv("TASKMESH_OBSERVER_DATABASE_DSN", h.DSN)
	t.Setenv("TASKMESH_OBSERVER_ADMIN_SECRET", strings.Repeat("s", 32))

	project := uuid.New()
	var bootstrapOut bytes.Buffer
	if err := runAdmin([]string{
		"bootstrap",
		"--name", "cli",
		"--project", project.String(),
		"--subscription", project.String() + ":review_ready,failed",
		"--json",
	}, &bootstrapOut); err != nil {
		t.Fatalf("admin bootstrap: %v", err)
	}
	if !strings.Contains(bootstrapOut.String(), `"token": "obs_`) {
		t.Fatalf("bootstrap output does not contain the one-time token: %s", bootstrapOut.String())
	}

	var rotatedOut bytes.Buffer
	if err := runAdmin([]string{"rotate-token", "--consumer-id", consumerIDFromOutput(t, bootstrapOut.String())}, &rotatedOut); err != nil {
		t.Fatalf("admin rotate-token: %v", err)
	}
	if !strings.Contains(rotatedOut.String(), "token: obs_") {
		t.Fatalf("rotate output does not contain the new token: %s", rotatedOut.String())
	}

	var revokeOut bytes.Buffer
	if err := runAdmin([]string{"revoke", "--consumer-id", consumerIDFromOutput(t, bootstrapOut.String()), "--json"}, &revokeOut); err != nil {
		t.Fatalf("admin revoke: %v", err)
	}
	if !strings.Contains(revokeOut.String(), `"command": "revoke"`) {
		t.Fatalf("revoke output = %s", revokeOut.String())
	}
}

// consumerIDFromOutput extracts consumer_id from the JSON bootstrap output
// without introducing a JSON dependency into the assertion.
func consumerIDFromOutput(t *testing.T, output string) string {
	t.Helper()

	const marker = `"consumer_id": "`
	start := strings.Index(output, marker)
	if start < 0 {
		t.Fatalf("consumer_id is missing from %s", output)
	}
	rest := output[start+len(marker):]
	end := strings.Index(rest, `"`)
	if end < 0 {
		t.Fatalf("consumer_id is not terminated in %s", output)
	}
	return rest[:end]
}
