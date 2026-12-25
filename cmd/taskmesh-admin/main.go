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
  taskmesh-admin advance-base --project NAME TASK_ID --run RUN_ID \
                             --expected-revision N --request-key KEY \
                             [--skip-fetch-check] [--dry-run]
  taskmesh-admin cancel      --project NAME TASK_ID --reason TEXT
  taskmesh-admin maintenance staged [--ttl DURATION] [--limit N] [--dry-run]
  taskmesh-admin version

Common flags:
  --dsn URL            PostgreSQL connection string (default: $TASKMESH_DATABASE_URL)

Bootstrap and agent flags:
  --scope LIST         Comma separated scopes (tasks:read,tasks:create,tasks:execute,review,administration)
  --capability LIST    Comma separated capabilities (managed_execution,http)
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
// The advance-base command also accepts the task identifier between flags:
// its flags are moved in front of the positional task identifier so that the
// documented "--project NAME TASK_ID --run RUN_ID ..." form parses.
func commandArgs(args []string) []string {
	if len(args) == 0 {
		return nil
	}
	switch args[0] {
	case "maintenance":
		if len(args) > 1 && args[1] == "staged" {
			return append(append([]string{}, args[2:]...), args[1])
		}
		return args[1:]
	case "advance-base":
		return reorderAdvanceBaseArgs(args[1:])
	default:
		return args[1:]
	}
}

// reorderAdvanceBaseArgs moves the flags of advance-base in front of its
// positional task identifier. The flags with a separate value consume the
// next argument, so that value is not mistaken for the task identifier.
func reorderAdvanceBaseArgs(args []string) []string {
	valueFlags := map[string]bool{
		"dsn": true, "project": true, "agent": true, "name": true,
		"scope": true, "capability": true, "source": true, "result": true,
		"branch": true, "allowed-hosts": true, "status": true, "limit": true,
		"reason": true, "request-key": true, "additional-attempts": true,
		"title": true, "instructions": true, "accept": true, "policy": true,
		"review-policy": true, "depends-on": true, "git-profile": true,
		"base-commit": true, "max-attempts": true, "priority": true,
		"ttl": true, "run": true, "expected-revision": true,
	}
	flags := make([]string, 0, len(args))
	positionals := make([]string, 0, 1)
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg == "--" {
			positionals = append(positionals, args[i+1:]...)
			break
		}
		if strings.HasPrefix(arg, "-") && arg != "-" {
			flags = append(flags, arg)
			name := strings.TrimLeft(arg, "-")
			if strings.Contains(name, "=") {
				continue
			}
			if valueFlags[name] && i+1 < len(args) {
				i++
				flags = append(flags, args[i])
			}
			continue
		}
		positionals = append(positionals, arg)
	}
	return append(flags, positionals...)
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
	runID := flags.String("run", "", "the salvaged run of the task")
	expectedRevision := flags.Int64("expected-revision", 0, "the expected revision of the task")
	skipFetchCheck := flags.Bool("skip-fetch-check", false, "skip the source remote fetch check")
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
	case "advance-base":
		if len(flags.Args()) < 1 {
			return errors.New("the identifier of the task is required")
		}
		return advanceBase(ctx, out, pool, service, *projectName, *agentName,
			flags.Args()[0], *runID, *expectedRevision, *requestKey,
			*skipFetchCheck, *dryRun, *asJSON)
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
// events: it only deletes artifact metadata and the content below the
// artifact root. The artifact root comes from TASKMESH_ARTIFACTS_ROOT_DIR,
// because the content lives on the same volume as the API.
func maintenanceStaged(ctx context.Context, out io.Writer, pool *pgxpool.Pool,
	dsn string, ttl time.Duration, limit int, dryRun, asJSON bool) error {

	root, configuredTTL, err := maintenanceSettings(dsn)
	if err != nil {
		return err
	}
	if ttl <= 0 {
		ttl = configuredTTL
	}
	if ttl <= 0 {
		return errors.New("the staged TTL must be positive")
	}
	if limit <= 0 {
		limit = maintenance.DefaultBatchSize
	}

	service, err := maintenance.New(pool, maintenance.Config{
		Root:      root,
		TTL:       ttl,
		BatchSize: limit,
		DryRun:    dryRun,
	})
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

// maintenanceSettings resolves the artifact root and the staged TTL from the
// server configuration.
//
// Only the artifact settings and the connection string are read: the CLI
// must not require a full server environment, but it must honour the same
// TASKMESH_ARTIFACTS_STAGED_TTL value as the API.
func maintenanceSettings(dsn string) (root string, ttl time.Duration, err error) {
	cfg, err := config.LoadFrom(func(name string) (string, bool) {
		switch name {
		case "TASKMESH_DATABASE_DSN":
			return dsn, dsn != ""
		case "TASKMESH_ARTIFACTS_ROOT_DIR", "TASKMESH_ARTIFACTS_STAGED_TTL":
			return os.LookupEnv(name)
		default:
			return "", false
		}
	})
	if err != nil {
		return "", 0, err
	}
	return cfg.Artifacts.RootDir, cfg.Artifacts.StagedTTL, nil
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
