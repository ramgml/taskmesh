//go:build integration

package main

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// dsnFor returns the connection string of the test database with the given
// schema applied.
func dsnFor(t *testing.T, h *testkit.Harness) string {
	t.Helper()
	dsn, err := testkit.DSN()
	if err != nil {
		t.Fatalf("testkit: %v", err)
	}
	return dsn + "&search_path=" + h.Schema
}

func newHarness(t *testing.T) *testkit.Harness {
	t.Helper()
	return testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
}

func TestMaintenanceStagedDryRun(t *testing.T) {
	h := newHarness(t)
	dsn := dsnFor(t, h)
	t.Setenv("TASKMESH_ARTIFACTS_ROOT_DIR", t.TempDir())
	t.Setenv("TASKMESH_ARTIFACTS_STAGED_TTL", "2h")

	var out bytes.Buffer
	err := run([]string{"maintenance", "staged", "--dsn", dsn, "--dry-run"}, &out)
	if err != nil {
		t.Fatalf("maintenance staged: %v", err)
	}
	if !strings.Contains(out.String(), "staged artifacts:") {
		t.Fatalf("output must contain the summary:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "dry run: nothing was deleted") {
		t.Fatalf("output must report the dry run:\n%s", out.String())
	}
}

func TestMaintenanceRequiresASubcommand(t *testing.T) {
	h := newHarness(t)
	dsn := dsnFor(t, h)

	var out bytes.Buffer
	err := run([]string{"maintenance", "--dsn", dsn}, &out)
	if err == nil {
		t.Fatal("a missing maintenance subcommand must fail")
	}
}

func TestBootstrapPrintsTokenExactlyOnce(t *testing.T) {
	h := newHarness(t)
	dsn := dsnFor(t, h)

	var out bytes.Buffer
	err := run([]string{"bootstrap", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker",
		"--scope", "tasks:read,tasks:execute"}, &out)
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}

	output := out.String()
	if !strings.Contains(output, "token: tm_") {
		t.Fatalf("output must contain a token:\n%s", output)
	}
	if !strings.Contains(output, "store the token now") {
		t.Fatalf("output must warn about the token:\n%s", output)
	}

	// The second run must not print a token again.
	out.Reset()
	err = run([]string{"bootstrap", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker"}, &out)
	if err != nil {
		t.Fatalf("bootstrap again: %v", err)
	}
	if strings.Contains(out.String(), "token: ") {
		t.Fatalf("the token must not be printed again:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "already exist") {
		t.Fatalf("output must report the existing identity:\n%s", out.String())
	}
}

func TestRotatePrintsNewToken(t *testing.T) {
	h := newHarness(t)
	dsn := dsnFor(t, h)

	var out bytes.Buffer
	if err := run([]string{"bootstrap", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker"}, &out); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
	first := out.String()

	out.Reset()
	if err := run([]string{"rotate", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker"}, &out); err != nil {
		t.Fatalf("rotate: %v", err)
	}
	if !strings.Contains(out.String(), "token: tm_") {
		t.Fatalf("rotation must print a token:\n%s", out.String())
	}
	if out.String() == first {
		t.Fatal("the rotation must produce a different output")
	}
}

func TestRevokeStopsAuthentication(t *testing.T) {
	h := newHarness(t)
	dsn := dsnFor(t, h)

	var out bytes.Buffer
	if err := run([]string{"bootstrap", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker"}, &out); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}

	out.Reset()
	if err := run([]string{"revoke", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker"}, &out); err != nil {
		t.Fatalf("revoke: %v", err)
	}
	if !strings.Contains(out.String(), "revoked") {
		t.Fatalf("output must report the revocation:\n%s", out.String())
	}
}

func TestGitProfileRequiresFlags(t *testing.T) {
	h := newHarness(t)
	dsn := dsnFor(t, h)

	var out bytes.Buffer
	err := run([]string{"git-profile", "--dsn", dsn, "--project", "alpha"}, &out)
	if err == nil {
		t.Fatal("the missing flags must be rejected")
	}
}

func TestUnknownCommandFails(t *testing.T) {
	var out bytes.Buffer
	if err := run([]string{"nonsense"}, &out); err == nil {
		t.Fatal("an unknown command must fail")
	}
}

func TestMain(m *testing.M) {
	os.Exit(m.Run())
}

func TestGrantsUpdatesTheScopes(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	dsn := dsnFor(t, h)

	var out bytes.Buffer
	if err := run([]string{"bootstrap", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker",
		"--scope", "tasks:read"}, &out); err != nil {
		t.Fatalf("bootstrap: %v", err)
	}

	out.Reset()
	if err := run([]string{"grants", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker",
		"--scope", "tasks:read,tasks:execute,review",
		"--capability", "http"}, &out); err != nil {
		t.Fatalf("grants: %v", err)
	}
	if !strings.Contains(out.String(), "tasks:execute") {
		t.Fatalf("the scopes must be reported:\n%s", out.String())
	}

	out.Reset()
	if err := run([]string{"list", "--dsn", dsn, "--project", "alpha"}, &out); err != nil {
		t.Fatalf("list: %v", err)
	}
	if !strings.Contains(out.String(), "agent worker") {
		t.Fatalf("the agent must be listed:\n%s", out.String())
	}
	if !strings.Contains(out.String(), "tasks:execute") {
		t.Fatalf("the scopes must be listed:\n%s", out.String())
	}
}
