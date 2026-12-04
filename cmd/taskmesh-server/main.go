// Command taskmesh-server serves the TaskMesh REST/OpenAPI and Remote MCP
// API.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"

	"github.com/taskmesh/taskmesh/internal/app"
	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/buildinfo"
	"github.com/taskmesh/taskmesh/internal/config"
	"github.com/taskmesh/taskmesh/internal/httpapi"
	"github.com/taskmesh/taskmesh/internal/logging"
	"github.com/taskmesh/taskmesh/internal/mcpserver"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
)

func main() {
	showVersion := flag.Bool("version", false, "print build information and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(buildinfo.Current())
		return
	}

	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "taskmesh-server: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := config.Load()
	if err != nil {
		return err
	}

	logger := logging.Logger(logging.Config{
		Level:  cfg.Logging.Level,
		Format: cfg.Logging.Format,
	})

	ctx, stop := signal.NotifyContext(context.Background(),
		os.Interrupt, syscall.SIGTERM)
	defer stop()

	pool, err := postgres.Connect(ctx, postgres.Config{
		DSN:             cfg.Database.DSN,
		MaxConns:        cfg.Database.MaxConns,
		MinConns:        cfg.Database.MinConns,
		ConnectTimeout:  cfg.Database.ConnectTimeout,
		ApplicationName: "taskmesh-server",
	})
	if err != nil {
		return err
	}
	defer pool.Close()

	storage, err := artifacts.NewLocalStorage(cfg.Artifacts.RootDir)
	if err != nil {
		return err
	}

	version := buildinfo.Current()
	health := app.NewHealthHandler(pool, cfg.Database.ConnectTimeout, version.Version)
	health.SetReady(false)

	authenticator := &auth.Authenticator{Store: pgauth.NewStore(pool)}

	taskService := tasks.NewService(pool)
	claimService := claim.NewService(pool)
	runService := runs.NewService(pool, runs.Limits{
		MaxEventBytes:      cfg.Limits.MaxEventBytes,
		MaxEventsPerRun:    cfg.Limits.MaxEventsPerRun,
		MaxEventsPerMinute: cfg.Limits.EventRatePerMinute,
	})
	commandService := commands.NewService(pool)
	artifactLimits := artifacts.DefaultLimits()
	artifactLimits.MaxArtifactBytes = cfg.Artifacts.MaxArtifactBytes
	artifactLimits = artifactLimits.Normalize()
	artifactService := artifacts.NewService(pool, storage, artifacts.WithLimits(artifactLimits))

	restHandler := httpapi.New(httpapi.Dependencies{
		Tasks:     taskService,
		Claims:    claimService,
		Runs:      runService,
		Commands:  commandService,
		Artifacts: artifactService,
		Auth:      authenticator,
		Health:    health,
		Limits: httpapi.Limits{
			MaxRequestBytes:         cfg.Limits.MaxRequestBytes,
			Timeout:                 cfg.HTTP.WriteTimeout,
			RateLimitPerMinute:      cfg.Limits.RateLimitPerMinute,
			RateBurst:               cfg.Limits.RateBurst,
			MaxArtifactBytes:        artifactLimits.MaxArtifactBytes,
			MaxArtifactRequestBytes: cfg.Artifacts.MaxRequestBytes,
		},
		RateLimiter: ratelimit.New(cfg.Limits.RateLimitPerMinute, cfg.Limits.RateBurst),
	})

	mcpHandler := mcpserver.Handler(mcpserver.Dependencies{
		Tasks:     taskService,
		Claims:    claimService,
		Runs:      runService,
		Commands:  commandService,
		Artifacts: artifactService,
		Auth:      authenticator,
		Limits: mcpserver.Limits{
			MaxRequestBytes:    cfg.Limits.MaxRequestBytes,
			RateLimitPerMinute: cfg.Limits.RateLimitPerMinute,
			RateBurst:          cfg.Limits.RateBurst,
			MaxArtifactBytes:   artifactLimits.MaxSmallArtifactBytes,
		},
		RateLimiter:                ratelimit.New(cfg.Limits.RateLimitPerMinute, cfg.Limits.RateBurst),
		DisableLocalhostProtection: cfg.HTTP.MCPDisableLocalhostProtection,
	})

	mux := http.NewServeMux()
	mux.Handle("/mcp", mcpHandler)
	mux.Handle("/v1/", restHandler)
	mux.Handle("/healthz", restHandler)
	mux.Handle("/readyz", restHandler)

	handler := mux

	server := &app.Server{
		ListenAddr:      cfg.HTTP.Addr,
		Handler:         handler,
		Logger:          logger,
		ReadTimeout:     cfg.HTTP.ReadTimeout,
		WriteTimeout:    cfg.HTTP.WriteTimeout,
		IdleTimeout:     cfg.HTTP.IdleTimeout,
		ShutdownTimeout: cfg.HTTP.ShutdownTimeout,
	}
	if err := server.Listen(); err != nil {
		return err
	}

	health.SetReady(true)
	logger.Info("taskmesh-server started",
		slog.String("address", server.BoundAddr()),
		slog.String("version", version.Version),
		slog.String("commit", version.Commit),
	)

	if err := server.Serve(ctx); err != nil && !errors.Is(err, context.Canceled) {
		return err
	}
	logger.Info("taskmesh-server stopped")
	return nil
}
