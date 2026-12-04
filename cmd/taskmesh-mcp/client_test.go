//go:build integration

package main

import (
	"context"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/mcpserver"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// buildClient builds the universal stdio client for the test.
func buildClient(t *testing.T) string {
	t.Helper()

	binary := filepath.Join(t.TempDir(), "taskmesh-mcp")
	cmd := exec.Command("go", "build", "-o", binary, ".")
	cmd.Dir = "."
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build the client: %v: %s", err, output)
	}
	return binary
}

// TestStockClientWorksOverStdio проверяет, что обычный MCP-клиент работает
// через универсальный stdio client.
//
// Это тот путь, который использует harness без поддержки Streamable HTTP:
// клиент запускает taskmesh-mcp, а тот пересылает сообщения на сервер.
func TestStockClientWorksOverStdio(t *testing.T) {
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	ctx := context.Background()

	store := pgauth.NewStore(h.Pool)
	project, err := store.CreateProject(ctx, "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	raw, hash, err := auth.DefaultTokenIssuer().Generate()
	if err != nil {
		t.Fatalf("Generate: %v", err)
	}
	_, err = store.CreateAgent(ctx, domain.Agent{
		ProjectID: project.ID,
		Name:      "worker",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead, domain.ScopeTasksCreate, domain.ScopeTasksExecute,
		},
		TokenHash: hash,
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}

	storage, err := artifacts.NewLocalStorage(t.TempDir())
	if err != nil {
		t.Fatalf("NewLocalStorage: %v", err)
	}

	handler := mcpserver.Handler(mcpserver.Dependencies{
		Tasks:     tasks.NewService(h.Pool),
		Claims:    claim.NewService(h.Pool),
		Runs:      runs.NewService(h.Pool, runs.DefaultLimits()),
		Commands:  commands.NewService(h.Pool),
		Artifacts: artifacts.NewService(h.Pool, storage),
		Auth:      &auth.Authenticator{Store: store},
	})

	binary := buildClient(t)

	server := httptest.NewServer(handler)
	defer server.Close()

	command := exec.Command(binary,
		"--url", server.URL,
		"--token", raw,
		"--timeout", "60s")
	command.Env = append(os.Environ(), "HOME="+t.TempDir())

	client := mcp.NewClient(&mcp.Implementation{Name: "stock", Version: "1.0.0"}, nil)
	session, err := client.Connect(ctx, &mcp.CommandTransport{Command: command}, nil)
	if err != nil {
		t.Fatalf("Connect over stdio: %v", err)
	}
	defer func() { _ = session.Close() }()

	tools, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatalf("ListTools: %v", err)
	}
	names := make(map[string]bool, len(tools.Tools))
	for _, tool := range tools.Tools {
		names[tool.Name] = true
	}
	for _, expected := range []string{"task_create", "task_claim", "task_complete"} {
		if !names[expected] {
			t.Fatalf("the tool %q must be listed", expected)
		}
	}

	result, err := session.CallTool(ctx, &mcp.CallToolParams{
		Name:      "task_create",
		Arguments: map[string]any{"title": "задача из stdio-клиента"},
	})
	if err != nil {
		t.Fatalf("CallTool: %v", err)
	}
	if result.IsError {
		t.Fatalf("the tool failed: %s", result.Content[0])
	}

}
