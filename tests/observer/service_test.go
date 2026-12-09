//go:build integration

package observer_test

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	observerApp "github.com/taskmesh/taskmesh/internal/observer/app"
	"github.com/taskmesh/taskmesh/internal/observer/config"
	observerMigrate "github.com/taskmesh/taskmesh/internal/observer/migrate"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

// serviceConfig builds a runtime configuration bound to ephemeral loopback
// ports, so the test never races with another process for a fixed port.
func serviceConfig(dsn string) config.Config {
	cfg := config.Default()
	cfg.Database.DSN = dsn
	cfg.Database.MaxConns = 4
	cfg.Database.MinConns = 0
	cfg.Database.ConnectTimeout = 5 * time.Second
	cfg.HTTP.Addr = "127.0.0.1:0"
	cfg.HTTP.AdminAddr = "127.0.0.1:0"
	cfg.HTTP.ShutdownTimeout = 5 * time.Second
	return cfg
}

func discardLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func get(t *testing.T, url string) (int, string) {
	t.Helper()

	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer response.Body.Close()

	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read the body of %s: %v", url, err)
	}
	return response.StatusCode, strings.TrimSpace(string(body))
}

// TestObserverServiceProbes verifies the public liveness probe, the
// administrative readiness probe and the graceful shutdown of both listeners.
func TestObserverServiceProbes(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	application, err := observerApp.New(context.Background(), serviceConfig(h.DSN), discardLogger())
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := application.Listen(); err != nil {
		application.Close()
		t.Fatalf("Listen: %v", err)
	}

	publicAddress := application.PublicAddr()
	adminAddress := application.AdminAddr()

	serveCtx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- application.Serve(serveCtx) }()

	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("Serve did not return after the context was cancelled")
		}
		application.Close()
	}
	defer stop()

	if status, body := get(t, "http://"+publicAddress+"/v1/observer/healthz"); status != http.StatusOK {
		t.Fatalf("public healthz status = %d, want 200", status)
	} else if body != `{"status":"ok"}` {
		t.Fatalf("public healthz body = %q", body)
	}

	// The healthz probe never touches the database; readiness lives on the
	// administrative listener only.
	if status, _ := get(t, "http://"+publicAddress+"/readyz"); status != http.StatusNotFound {
		t.Errorf("public /readyz status = %d, want 404", status)
	}
	if status, _ := get(t, "http://"+publicAddress+"/v1/observer/tasks"); status != http.StatusUnauthorized {
		// The consumer API is served on the public listener and authenticates
		// with a bearer token (API-003); without one it is 401, not 404.
		t.Errorf("public /v1/observer/tasks status = %d, want 401", status)
	}

	if status, body := get(t, "http://"+adminAddress+"/readyz"); status != http.StatusOK {
		t.Fatalf("admin readyz status = %d (%s), want 200", status, body)
	} else if body != `{"status":"ready"}` {
		t.Fatalf("admin readyz body = %q", body)
	}

	stop()

	// The graceful shutdown must release both ports.
	for _, address := range []string{publicAddress, adminAddress} {
		listener, err := net.Listen("tcp", address)
		if err != nil {
			t.Fatalf("port %s was not released: %v", address, err)
		}
		_ = listener.Close()
	}
}

// TestObserverServiceRefusesUnmigratedSchema verifies that the runtime never
// migrates: an empty observer schema is a startup error.
func TestObserverServiceRefusesUnmigratedSchema(t *testing.T) {
	h := testkit.New(t, testkit.Options{WithoutObserverMigrations: true})

	application, err := observerApp.New(context.Background(), serviceConfig(h.DSN), discardLogger())
	if err == nil {
		application.Close()
		t.Fatal("app.New on an unmigrated database succeeded")
	}
	if !errors.Is(err, observerMigrate.ErrSchemaNotMigrated) {
		t.Fatalf("app.New error = %v, want ErrSchemaNotMigrated", err)
	}
}
