// Command taskmesh-admin is the administrative CLI of TaskMesh.
//
// The command creates projects, agents and Git remote profiles, and manages
// the credential lifecycle. It never prints a stored token: a raw token is
// shown exactly once, when it is issued (SPEC §23 SEC-005).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/admin"
	"github.com/taskmesh/taskmesh/internal/artifacts"
	"github.com/taskmesh/taskmesh/internal/buildinfo"
	"github.com/taskmesh/taskmesh/internal/config"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/maintenance"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
)

const usage = `taskmesh-admin manages projects, agents and credentials of TaskMesh.

Usage:
  taskmesh-admin bootstrap   --project NAME --agent NAME [flags]
  taskmesh-admin project     --name NAME
  taskmesh-admin agent       --project NAME --name NAME [flags]
  taskmesh-admin git-profile --project NAME --name NAME --source URL --result URL --branch BRANCH
  taskmesh-admin rotate      --agent NAME --project NAME
  taskmesh-admin revoke      --agent NAME --project NAME
  taskmesh-admin grants      --agent NAME --project NAME --scope LIST --capability LIST
  taskmesh-admin list        [--project NAME]
  taskmesh-admin migrate
  taskmesh-admin create-task --project NAME --title TEXT --instructions TEXT \
                             [--review-policy none|required] [flags]
  taskmesh-admin tasks       [--project NAME] [--status STATUS]
  taskmesh-admin stale       [--project NAME]
  taskmesh-admin events      TASK_ID [--project NAME]
  taskmesh-admin requeue     --project NAME TASK_ID [--additional-attempts N]
  taskmesh-admin cancel      --project NAME TASK_ID --reason TEXT
  taskmesh-admin maintenance staged [--ttl DURATION] [--limit N] [--dry-run]
  taskmesh-admin artifacts migrate --from filesystem|s3 --to s3|filesystem
                             [--dry-run] [--continue] [--manifest FILE] [--json]
  taskmesh-admin version

Common flags:
  --dsn URL            PostgreSQL connection string (default: $TASKMESH_DATABASE_URL)

Bootstrap and agent flags:
  --scope LIST         Comma separated scopes (tasks:read,tasks:create,tasks:execute,review,administration)
  --capability LIST    Comma separated capabilities (managed_execution,http,worker,tester)
  --rotate             Issue a new token for an existing agent

Create-task flags:
  --review-policy VALUE
                       The review policy of the task: none or required (default: none)
`

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "taskmesh-admin: %v\n", err)
		os.Exit(1)
	}
}

// commandArgs normalizes the arguments of a command.
//
// The standard flag package stops parsing at the first non-flag argument, so
// the subcommand of the maintenance command is moved behind the flags. Both
// "maintenance staged --dsn URL" and "maintenance --dsn URL staged" work.
func commandArgs(args []string) []string {
	if len(args) == 0 {
		return args
	}
	if (args[0] == "maintenance" || args[0] == "artifacts") && len(args) > 1 &&
		(args[1] == "staged" || args[1] == "migrate") {
		return append(append([]string{}, args[2:]...), args[1])
	}
	return args[1:]
}

// run executes the command and writes its output to out.
func run(args []string, out io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, usage)
		return errors.New("a command is required")
	}

	switch args[0] {
	case "version":
		fmt.Println(buildinfo.Current())
		return nil
	case "help", "-h", "--help":
		fmt.Print(usage)
		return nil
	}

	flags := flag.NewFlagSet("taskmesh-admin "+args[0], flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.Usage = func() { fmt.Fprint(os.Stderr, usage) }

	dsn := flags.String("dsn", "", "PostgreSQL connection string")
	projectName := flags.String("project", "", "project name")
	agentName := flags.String("agent", "", "agent name")
	name := flags.String("name", "", "resource name")
	scopes := flags.String("scope", "", "comma separated scopes")
	capabilities := flags.String("capability", "", "comma separated capabilities")
	sourceRemote := flags.String("source", "", "source git remote")
	resultRemote := flags.String("result", "", "result git remote")
	targetBranch := flags.String("branch", "", "target branch")
	allowedHosts := flags.String("allowed-hosts", "", "comma separated allowed git hosts")
	rotateFlag := flags.Bool("rotate", false, "issue a new token for an existing agent")
	statusFilter := flags.String("status", "", "comma separated task statuses")
	limit := flags.Int("limit", 50, "the largest number of the returned rows")
	asJSON := flags.Bool("json", false, "print the answer as JSON")
	reason := flags.String("reason", "", "the reason of the requeue")
	requestKey := flags.String("request-key", "", "the idempotency key of the command")
	additionalAttempts := flags.Int("additional-attempts", 0, "the additional attempts of the task")
	title := flags.String("title", "", "the title of the task")
	instructions := flags.String("instructions", "", "the brief of the task")
	criteria := flags.String("accept", "", "comma separated acceptance criteria")
	policy := flags.String("policy", "any", "the execution policy of the task")
	reviewPolicy := flags.String("review-policy", "", "the review policy of the task")
	dependsOn := flags.String("depends-on", "", "comma separated identifiers of the dependencies")
	gitProfile := flags.String("git-profile", "", "the Git remote profile of the task")
	baseCommit := flags.String("base-commit", "", "the base commit of the task")
	maxAttempts := flags.Int("max-attempts", 3, "the failure budget of the task")
	priority := flags.Int("priority", 0, "the priority of the task")
	ttl := flags.Duration("ttl", 0, "the retention of staged artifacts (default: TASKMESH_ARTIFACTS_STAGED_TTL)")
	dryRun := flags.Bool("dry-run", false, "report the planned maintenance without changing anything")
	fromBackend := flags.String("from", "", "migration source backend: filesystem or s3")
	toBackend := flags.String("to", "", "migration destination backend: filesystem or s3")
	manifestPath := flags.String("manifest", "", "append the migration manifest to this file")
	continueOnError := flags.Bool("continue", false, "continue the migration after a failed artifact")

	if err := flags.Parse(commandArgs(args)); err != nil {
		return err
	}
	// The connection string comes from the flag or from the environment.
	// The server and the administrative CLI use the same variable names, so
	// a deployment needs one configuration for both binaries.
	resolved := *dsn
	if resolved == "" {
		resolved = os.Getenv("TASKMESH_DATABASE_DSN")
	}
	if resolved == "" {
		resolved = os.Getenv("TASKMESH_DATABASE_URL")
	}
	if resolved == "" {
		return errors.New("--dsn or TASKMESH_DATABASE_DSN is required")
	}
	*dsn = resolved

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// The migration runs before the pool: the schema must exist before
	// the administrative commands touch it.
	if args[0] == "migrate" {
		return migrate(ctx, out, *dsn)
	}

	pool, err := postgres.Connect(ctx, postgres.Config{
		DSN:             *dsn,
		ApplicationName: "taskmesh-admin",
	})
	if err != nil {
		return err
	}
	defer pool.Close()

	service := admin.NewService(pgauth.NewStore(pool))

	switch args[0] {
	case "bootstrap":
		return bootstrap(ctx, out, service, *projectName, *agentName, *scopes, *capabilities, *rotateFlag)
	case "project":
		if *name == "" {
			return errors.New("--name is required")
		}
		project, err := service.CreateProject(ctx, *name)
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "project %s created (%s)\n", project.Name, project.ID)
		return nil
	case "agent":
		return createAgent(ctx, out, service, *projectName, *name, *scopes, *capabilities)
	case "git-profile":
		return createGitProfile(ctx, out, service, *projectName, *name, *sourceRemote,
			*resultRemote, *targetBranch, *allowedHosts)
	case "rotate":
		return rotateToken(ctx, out, service, *projectName, *agentName)
	case "revoke":
		return revoke(ctx, out, service, *projectName, *agentName)
	case "grants":
		return grants(ctx, out, service, *projectName, *agentName, *scopes, *capabilities)
	case "list":
		return list(ctx, out, service, *projectName)
	case "tasks":
		return listTasks(ctx, out, pool, service, *projectName, *statusFilter, *limit, *asJSON)
	case "stale":
		return listStale(ctx, out, pool, *limit, *asJSON)
	case "requeue":
		if len(flags.Args()) < 1 {
			return errors.New("the identifier of the task is required")
		}
		return requeueTask(ctx, out, pool, service, *projectName, *agentName,
			flags.Args()[0], *reason, *requestKey, *additionalAttempts, *asJSON)
	case "create-task":
		return createTask(ctx, out, pool, service, *projectName, *agentName,
			*title, *instructions, *criteria, *policy, *reviewPolicy, *capabilities,
			*dependsOn, *requestKey, *maxAttempts, *priority, *gitProfile,
			*baseCommit, *asJSON)
	case "cancel":
		if len(flags.Args()) < 1 {
			return errors.New("the identifier of the task is required")
		}
		return cancelTask(ctx, out, pool, service, *projectName, *agentName,
			flags.Args()[0], *reason, *requestKey, *asJSON)
	case "events":
		if len(flags.Args()) < 1 {
			return errors.New("the identifier of the task is required")
		}
		return listEvents(ctx, out, pool, flags.Args()[0], *limit, *asJSON)
	case "artifacts":
		if len(flags.Args()) < 1 || flags.Args()[0] != "migrate" {
			return errors.New("the artifacts command is required: migrate")
		}
		// A migration copies and verifies every object; the 30 second
		// command timeout of the other admin commands does not apply.
		return artifactsMigrate(context.Background(), out, pool, *dsn, *fromBackend,
			*toBackend, *dryRun, *continueOnError, *manifestPath, *asJSON)
	case "maintenance":
		if len(flags.Args()) < 1 {
			return errors.New("the maintenance command is required")
		}
		if flags.Args()[0] != "staged" {
			return fmt.Errorf("unknown maintenance command %q", flags.Args()[0])
		}
		return maintenanceStaged(ctx, out, pool, *dsn, *ttl, *limit, *dryRun, *asJSON)
	default:
		fmt.Fprint(os.Stderr, usage)
		return fmt.Errorf("unknown command %q", args[0])
	}
}

func bootstrap(ctx context.Context, out io.Writer, service *admin.Service, project, agent,
	scopes, capabilities string, rotate bool) error {

	if project == "" || agent == "" {
		return errors.New("--project and --agent are required")
	}

	result, err := service.Bootstrap(ctx, admin.BootstrapOptions{
		ProjectName:  project,
		AgentName:    agent,
		Scopes:       parseScopes(scopes),
		Capabilities: parseCapabilities(capabilities),
		RotateToken:  rotate,
	})
	if err != nil {
		return err
	}

	switch {
	case result.Created:
		fmt.Fprintf(out, "project %s (%s) and agent %s (%s) created\n",
			result.Project.Name, result.Project.ID, result.Agent.Name, result.Agent.ID)
	case result.Token != "":
		fmt.Fprintf(out, "project %s (%s) and agent %s (%s) exist, token rotated\n",
			result.Project.Name, result.Project.ID, result.Agent.Name, result.Agent.ID)
	default:
		fmt.Fprintf(out, "project %s (%s) and agent %s (%s) already exist, no token issued\n",
			result.Project.Name, result.Project.ID, result.Agent.Name, result.Agent.ID)
	}

	if result.Token != "" {
		fmt.Fprintf(out, "token: %s\n", result.Token)
		fmt.Fprintln(out, "store the token now, it is not recoverable")
	}
	return nil
}

func createAgent(ctx context.Context, out io.Writer, service *admin.Service, project, name,
	scopes, capabilities string) error {

	if project == "" || name == "" {
		return errors.New("--project and --name are required")
	}

	projectID, err := projectIDByName(ctx, service, project)
	if err != nil {
		return err
	}

	agent, token, err := service.CreateAgent(ctx, projectID, name,
		parseScopes(scopes), parseCapabilities(capabilities))
	if err != nil {
		return err
	}

	fmt.Fprintf(out, "agent %s (%s) created in project %s\n", agent.Name, agent.ID, project)
	fmt.Fprintf(out, "token: %s\n", token)
	fmt.Fprintln(out, "store the token now, it is not recoverable")
	return nil
}

func createGitProfile(ctx context.Context, out io.Writer, service *admin.Service, project, name,
	source, result, branch, hosts string) error {

	if project == "" || name == "" || source == "" || result == "" || branch == "" {
		return errors.New("--project, --name, --source, --result and --branch are required")
	}

	projectID, err := projectIDByName(ctx, service, project)
	if err != nil {
		return err
	}

	// A profile of the same name is updated: the tasks of the project refer
	// to the profile by name, and a second profile with the same name would
	// make the choice of the profile ambiguous.
	profiles, err := service.GitProfiles(ctx, projectID)
	if err != nil {
		return err
	}
	for _, existing := range profiles {
		if existing.Name != name {
			continue
		}
		updated, err := service.UpdateGitProfile(ctx, domain.GitProfile{
			ID:              existing.ID,
			ProjectID:       projectID,
			Name:            name,
			SourceRemote:    source,
			ResultRemote:    result,
			TargetBranch:    branch,
			AllowedHosts:    splitList(hosts),
			ResultRefPrefix: existing.ResultRefPrefix,
		})
		if err != nil {
			return err
		}
		fmt.Fprintf(out, "git profile %s (%s) updated for project %s (allowed hosts: %s)\n",
			updated.Name, updated.ID, project, strings.Join(updated.AllowedHosts, ","))
		return nil
	}

	profile, err := service.CreateGitProfile(ctx, domain.GitProfile{
		ProjectID:    projectID,
		Name:         name,
		SourceRemote: source,
		ResultRemote: result,
		TargetBranch: branch,
		AllowedHosts: splitList(hosts),
	})
	if err != nil {
		return err
	}

	fmt.Fprintf(out, "git profile %s (%s) created for project %s (allowed hosts: %s)\n",
		profile.Name, profile.ID, project, strings.Join(profile.AllowedHosts, ","))
	return nil
}

func rotateToken(ctx context.Context, out io.Writer, service *admin.Service, project, agent string) error {
	if project == "" || agent == "" {
		return errors.New("--project and --agent are required")
	}

	projectID, err := projectIDByName(ctx, service, project)
	if err != nil {
		return err
	}
	agentID, err := agentIDByName(ctx, service, projectID, agent)
	if err != nil {
		return err
	}

	token, err := service.RotateToken(ctx, agentID)
	if err != nil {
		return err
	}
	fmt.Fprintf(out, "token: %s\n", token)
	fmt.Fprintln(out, "store the token now, it is not recoverable")
	return nil
}

func revoke(ctx context.Context, out io.Writer, service *admin.Service, project, agent string) error {
	if project == "" || agent == "" {
		return errors.New("--project and --agent are required")
	}

	projectID, err := projectIDByName(ctx, service, project)
	if err != nil {
		return err
	}
	agentID, err := agentIDByName(ctx, service, projectID, agent)
	if err != nil {
		return err
	}
	if err := service.RevokeToken(ctx, agentID); err != nil {
		return err
	}
	fmt.Fprintf(out, "agent %s revoked\n", agent)
	return nil
}

// grants replaces the scopes and the capabilities of an agent.
func grants(ctx context.Context, out io.Writer, service *admin.Service,
	project, agent, scopes, capabilities string) error {

	if project == "" || agent == "" {
		return errors.New("--project and --agent are required")
	}

	projectID, err := projectIDByName(ctx, service, project)
	if err != nil {
		return err
	}
	agentID, err := agentIDByName(ctx, service, projectID, agent)
	if err != nil {
		return err
	}

	updated, err := service.UpdateGrants(ctx, agentID,
		parseScopes(scopes), parseCapabilities(capabilities))
	if err != nil {
		return err
	}

	fmt.Fprintf(out, "agent %s updated\n", updated.Name)
	fmt.Fprintf(out, "scopes: %s\n", joinScopes(updated.Scopes))
	fmt.Fprintf(out, "capabilities: %s\n", joinCapabilities(updated.Capabilities))
	return nil
}

// list prints the projects and the agents of the deployment.
func list(ctx context.Context, out io.Writer, service *admin.Service, project string) error {
	projects, err := service.Projects(ctx)
	if err != nil {
		return err
	}

	for _, item := range projects {
		if project != "" && item.Name != project {
			continue
		}
		fmt.Fprintf(out, "project %s (%s)\n", item.Name, item.ID)

		agents, err := service.Agents(ctx, item.ID)
		if err != nil {
			return err
		}
		for _, agent := range agents {
			fmt.Fprintf(out, "  agent %s (%s) scopes=%s capabilities=%s revoked=%t\n",
				agent.Name, agent.ID, joinScopes(agent.Scopes),
				joinCapabilities(agent.Capabilities), agent.RevokedAt != nil)
		}

		profiles, err := service.GitProfiles(ctx, item.ID)
		if err != nil {
			return err
		}
		for _, profile := range profiles {
			fmt.Fprintf(out, "  git profile %s (%s) source=%s result=%s branch=%s\n",
				profile.Name, profile.ID, profile.SourceRemote,
				profile.ResultRemote, profile.TargetBranch)
		}
	}
	return nil
}

// joinScopes renders the scopes of an agent.
func joinScopes(scopes []domain.Scope) string {
	values := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		values = append(values, string(scope))
	}
	return strings.Join(values, ",")
}

// joinCapabilities renders the capabilities of an agent.
func joinCapabilities(capabilities []domain.Capability) string {
	values := make([]string, 0, len(capabilities))
	for _, capability := range capabilities {
		values = append(values, string(capability))
	}
	return strings.Join(values, ",")
}

// migrate applies the pending schema migrations.
//
// The command exists so that a deployment never needs manual SQL.
func migrate(ctx context.Context, out io.Writer, dsn string) error {
	if dsn == "" {
		return errors.New("--dsn or TASKMESH_DATABASE_DSN is required")
	}
	if err := postgres.Migrate(ctx, dsn); err != nil {
		return err
	}
	fmt.Fprintln(out, "the schema is up to date")
	return nil
}

func projectIDByName(ctx context.Context, service *admin.Service, name string) (domain.ProjectID, error) {
	projects, err := service.Projects(ctx)
	if err != nil {
		return "", err
	}
	for _, project := range projects {
		if project.Name == name {
			return project.ID, nil
		}
	}
	return "", domain.NewError(domain.CodeNotFound, "project %q does not exist", name)
}

func agentIDByName(ctx context.Context, service *admin.Service,
	projectID domain.ProjectID, name string) (domain.AgentID, error) {

	agents, err := service.Agents(ctx, projectID)
	if err != nil {
		return "", err
	}
	for _, agent := range agents {
		if agent.Name == name {
			return agent.ID, nil
		}
	}
	return "", domain.NewError(domain.CodeNotFound, "agent %q does not exist", name)
}

func parseScopes(value string) []domain.Scope {
	parts := splitList(value)
	scopes := make([]domain.Scope, 0, len(parts))
	for _, part := range parts {
		scopes = append(scopes, domain.Scope(part))
	}
	return scopes
}

func parseCapabilities(value string) []domain.Capability {
	parts := splitList(value)
	capabilities := make([]domain.Capability, 0, len(parts))
	for _, part := range parts {
		capabilities = append(capabilities, domain.Capability(part))
	}
	return capabilities
}

// maintenanceStaged removes the expired staged artifacts of terminal runs.
//
// The command does not create task or run mutations and writes no audit
// events: it only deletes artifact metadata and the content of the
// configured backend. The backend comes from the same configuration as the
// API (TASKMESH_ARTIFACTS_BACKEND and, for s3, TASKMESH_ARTIFACTS_S3_*);
// a misconfigured backend fails before any metadata is deleted.
func maintenanceStaged(ctx context.Context, out io.Writer, pool *pgxpool.Pool,
	dsn string, ttl time.Duration, limit int, dryRun, asJSON bool) error {

	cfg, err := artifactSettings(dsn)
	if err != nil {
		return err
	}
	if ttl <= 0 {
		ttl = cfg.Artifacts.StagedTTL
	}
	if ttl <= 0 {
		return errors.New("the staged TTL must be positive")
	}
	if limit <= 0 {
		limit = maintenance.DefaultBatchSize
	}

	maintenanceCfg := maintenance.Config{
		Backend:   cfg.Artifacts.Backend,
		Root:      cfg.Artifacts.RootDir,
		TTL:       ttl,
		BatchSize: limit,
		DryRun:    dryRun,
	}
	if strings.EqualFold(cfg.Artifacts.Backend, artifacts.BackendS3) {
		s3Storage, err := artifacts.NewS3Storage(s3OptionsOf(cfg))
		if err != nil {
			return err
		}
		maintenanceCfg.S3 = s3Storage
	}

	service, err := maintenance.New(pool, maintenanceCfg)
	if err != nil {
		return err
	}
	stats, err := service.Run(ctx)

	if asJSON {
		encoded, encodeErr := json.MarshalIndent(stats, "", "  ")
		if encodeErr != nil {
			return encodeErr
		}
		if _, printErr := fmt.Fprintln(out, string(encoded)); printErr != nil {
			return printErr
		}
	} else {
		fmt.Fprintf(out,
			"staged artifacts: scanned=%d deleted=%d content_removed=%d skipped=%d orphans_removed=%d bytes_freed=%d\n",
			stats.Scanned, stats.Deleted, stats.ContentRemoved, stats.Skipped,
			stats.OrphansRemoved, stats.BytesFreed)
		if dryRun {
			fmt.Fprintln(out, "dry run: nothing was deleted")
		}
	}
	return err
}

// artifactsMigrate copies artifact content between the filesystem and S3
// backends and repoints the rows (S3_ARTIFACTS_PROPOSAL §7).
//
// The API must be stopped: there is no dual-write. Source content is never
// deleted, so the reverse migration is the rollback.
func artifactsMigrate(ctx context.Context, out io.Writer, pool *pgxpool.Pool,
	dsn, fromBackend, toBackend string, dryRun, continueOnError bool,
	manifestPath string, asJSON bool) error {

	fromBackend = strings.ToLower(strings.TrimSpace(fromBackend))
	toBackend = strings.ToLower(strings.TrimSpace(toBackend))
	valid := func(b string) bool {
		return b == artifacts.BackendFilesystem || b == artifacts.BackendS3
	}
	if !valid(fromBackend) || !valid(toBackend) || fromBackend == toBackend {
		return errors.New("--from and --to must be different backends: filesystem or s3")
	}
	cfg, err := artifactSettings(dsn)
	if err != nil {
		return err
	}
	// The migration pair is explicit on the command line; the storages are
	// built for that pair, not for the server's configured backend.
	pairCfg := cfg
	pairCfg.Artifacts.Backend = fromBackend
	from, err := storageForBackend(pairCfg, fromBackend)
	if err != nil {
		return err
	}
	to, err := storageForBackend(pairCfg, toBackend)
	if err != nil {
		return err
	}

	var manifest io.Writer
	if manifestPath != "" {
		file, err := os.OpenFile(manifestPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o600)
		if err != nil {
			return fmt.Errorf("open the manifest: %w", err)
		}
		defer func() { _ = file.Close() }()
		manifest = file
	}

	stats, err := artifacts.MigrateArtifacts(ctx, pool, from, to, artifacts.MigrationOptions{
		FromBackend: fromBackend,
		ToBackend:   toBackend,
		DryRun:      dryRun,
		Continue:    continueOnError,
		Manifest:    manifest,
	})
	if asJSON {
		encoded, encodeErr := json.MarshalIndent(stats, "", "  ")
		if encodeErr != nil {
			return encodeErr
		}
		if _, printErr := fmt.Fprintln(out, string(encoded)); printErr != nil {
			return printErr
		}
	} else {
		fmt.Fprintf(out,
			"artifacts migrate %s->%s: scanned=%d copied=%d reused=%d skipped=%d failed=%d\n",
			fromBackend, toBackend, stats.Scanned, stats.Copied, stats.Reused,
			stats.Skipped, stats.Failed)
		if dryRun {
			fmt.Fprintln(out, "dry run: nothing was copied or updated")
		}
	}
	return err
}

// s3OptionsOf maps the server configuration to S3 storage options.
func s3OptionsOf(cfg config.Config) artifacts.S3Options {
	return artifacts.S3Options{
		Endpoint:                cfg.Artifacts.S3Endpoint,
		Bucket:                  cfg.Artifacts.S3Bucket,
		Region:                  cfg.Artifacts.S3Region,
		AccessKeyID:             cfg.Artifacts.S3AccessKeyID,
		SecretAccessKey:         cfg.Artifacts.S3SecretAccessKey,
		SessionToken:            cfg.Artifacts.S3SessionToken,
		ForcePathStyle:          cfg.Artifacts.S3ForcePathStyle,
		MultipartThresholdBytes: cfg.Artifacts.S3MultipartThresholdBytes,
		PartSizeBytes:           cfg.Artifacts.S3PartSizeBytes,
		Concurrency:             cfg.Artifacts.S3Concurrency,
	}
}

// storageForBackend builds the named backend from the configuration.
func storageForBackend(cfg config.Config, backend string) (artifacts.Storage, error) {
	if backend == artifacts.BackendS3 {
		return artifacts.NewS3Storage(s3OptionsOf(cfg))
	}
	return artifacts.NewLocalStorage(cfg.Artifacts.RootDir)
}

// artifactSettings resolves the artifact configuration from the server
// configuration.
//
// Only the artifact settings and the connection string are read: the CLI
// must not require a full server environment, but it must honour the same
// backend, S3 and TTL values as the API.
func artifactSettings(dsn string) (config.Config, error) {
	return config.LoadFrom(func(name string) (string, bool) {
		switch {
		case name == "TASKMESH_DATABASE_DSN":
			return dsn, dsn != ""
		case strings.HasPrefix(name, "TASKMESH_ARTIFACTS_"):
			return os.LookupEnv(name)
		default:
			return "", false
		}
	})
}

// splitList splits a comma separated list of values.
func splitList(value string) []string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
