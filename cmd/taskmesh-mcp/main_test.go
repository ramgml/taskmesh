//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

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

// TestStdioClientForwardsMessages проверяет, что универсальный stdio client
// пересылает сообщения harness без изменения их смысла.
func TestStdioClientForwardsMessages(t *testing.T) {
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
	server := httptest.NewServer(handler)
	defer server.Close()

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"test","version":"1.0.0"}}}`,
		`{"jsonrpc":"2.0","method":"notifications/initialized"}`,
		`{"jsonrpc":"2.0","id":2,"method":"tools/list"}`,
		"",
	}, "\n")

	var output bytes.Buffer
	err = proxy(context.Background(), proxyOptions{
		endpoint: server.URL,
		token:    raw,
		timeout:  30 * time.Second,
		in:       strings.NewReader(input),
		out:      &output,
	})
	if err != nil {
		t.Fatalf("proxy: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(output.String()), "\n")
	if len(lines) < 2 {
		t.Fatalf("the client must answer every request:\n%s", output.String())
	}

	var initialize struct {
		Result struct {
			ServerInfo struct {
				Name string `json:"name"`
			} `json:"serverInfo"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &initialize); err != nil {
		t.Fatalf("decode initialize: %v: %s", err, lines[0])
	}
	if initialize.Result.ServerInfo.Name != "taskmesh" {
		t.Fatalf("server name = %q", initialize.Result.ServerInfo.Name)
	}

	var tools struct {
		Result struct {
			Tools []struct {
				Name string `json:"name"`
			} `json:"tools"`
		} `json:"result"`
	}
	if err := json.Unmarshal([]byte(lines[1]), &tools); err != nil {
		t.Fatalf("decode tools: %v: %s", err, lines[1])
	}
	if len(tools.Result.Tools) == 0 {
		t.Fatal("the tools must be listed")
	}
}
