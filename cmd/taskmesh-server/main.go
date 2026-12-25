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
	"strings"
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
	"github.com/taskmesh/taskmesh/internal/service/comments"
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

	storage, err := artifacts.NewConfiguredStorage(cfg.Artifacts)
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
	commentService := comments.NewService(pool)
	artifactLimits := artifacts.DefaultLimits()
	artifactLimits.MaxArtifactBytes = cfg.Artifacts.MaxArtifactBytes
	artifactLimits = artifactLimits.Normalize()
	artifactOptions := []artifacts.Option{artifacts.WithLimits(artifactLimits)}
	if strings.EqualFold(strings.TrimSpace(cfg.Artifacts.Backend), config.ArtifactBackendS3) {
		// Mixed rows exist while artifacts migrate from the filesystem to
		// S3: keep the local directory readable for not-yet-migrated rows.
		fsStorage, err := artifacts.NewLocalStorage(cfg.Artifacts.RootDir)
		if err != nil {
			return err
		}
		artifactOptions = append(artifactOptions, artifacts.WithStorage(artifacts.BackendFilesystem, fsStorage))
	}
	artifactService := artifacts.NewService(pool, storage, artifactOptions...)

	restHandler, mcpHandler := newHandlers(cfg, sharedDeps{
		tasks:          taskService,
		claims:         claimService,
		runs:           runService,
		commands:       commandService,
		comments:       commentService,
		artifacts:      artifactService,
		auth:           authenticator,
		health:         health,
		artifactLimits: artifactLimits,
	})

	handler := apiMux(restHandler, mcpHandler)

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

// sharedDeps are the services and middleware shared by the API profiles.
type sharedDeps struct {
	tasks          *tasks.Service
	claims         *claim.Service
	runs           *runs.Service
	commands       *commands.Service
	comments       *comments.Service
	artifacts      *artifacts.Service
	auth           *auth.Authenticator
	health         *app.HealthHandler
	artifactLimits artifacts.Limits
}

// newHandlers builds the REST and the MCP handlers of the API.
//
// Both profiles receive the same rate limiter: the budget belongs to the
// identity, not to the transport, so the configured rate and burst bound the
// requests of an identity across REST and MCP instead of granting it two
// independent budgets.
//
// The limiter lives in the memory of the process: the configured rate applies
// to one API process, and several replicas each enforce their own budget, so a
// strict global limit is not promised. This is deliberate — the limiter only
// protects the server and never takes part in the ownership protocol (see
// internal/ratelimit).
func newHandlers(cfg config.Config, deps sharedDeps) (rest, mcp http.Handler) {
	limiter := ratelimit.New(cfg.Limits.RateLimitPerMinute, cfg.Limits.RateBurst)

	rest = httpapi.New(httpapi.Dependencies{
		Tasks:     deps.tasks,
		Claims:    deps.claims,
		Runs:      deps.runs,
		Commands:  deps.commands,
		Comments:  deps.comments,
		Artifacts: deps.artifacts,
		Auth:      deps.auth,
		Health:    deps.health,
		Limits: httpapi.Limits{
			MaxRequestBytes:         cfg.Limits.MaxRequestBytes,
			Timeout:                 cfg.HTTP.WriteTimeout,
			RateLimitPerMinute:      cfg.Limits.RateLimitPerMinute,
			RateBurst:               cfg.Limits.RateBurst,
			MaxArtifactBytes:        deps.artifactLimits.MaxArtifactBytes,
			MaxArtifactRequestBytes: cfg.Artifacts.MaxRequestBytes,
		},
		RateLimiter: limiter,
	})

	mcp = mcpserver.Handler(mcpserver.Dependencies{
		Tasks:     deps.tasks,
		Claims:    deps.claims,
		Runs:      deps.runs,
		Commands:  deps.commands,
		Comments:  deps.comments,
		Artifacts: deps.artifacts,
		Auth:      deps.auth,
		Limits: mcpserver.Limits{
			MaxRequestBytes:    cfg.Limits.MaxRequestBytes,
			RateLimitPerMinute: cfg.Limits.RateLimitPerMinute,
			RateBurst:          cfg.Limits.RateBurst,
			MaxArtifactBytes:   deps.artifactLimits.MaxSmallArtifactBytes,
		},
		RateLimiter:                limiter,
		DisableLocalhostProtection: cfg.HTTP.MCPDisableLocalhostProtection,
	})

	return rest, mcp
}

// apiMux routes the requests to the REST and MCP profiles.
func apiMux(rest, mcp http.Handler) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("/mcp", mcp)
	mux.Handle("/v1/", rest)
	mux.Handle("/healthz", rest)
	mux.Handle("/readyz", rest)
	return mux
}
