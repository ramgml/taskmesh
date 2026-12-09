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

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/logging"
	observerauth "github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/config"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
)

const adminUsage = `taskmesh-observer admin manages observer consumers, their project
allowlist, subscriptions and bearer tokens. Administrative access is local:
the command uses TASKMESH_OBSERVER_DATABASE_DSN and the local
TASKMESH_OBSERVER_ADMIN_SECRET. A consumer token is never accepted here.

Usage:
  taskmesh-observer admin bootstrap     --name NAME --project UUID [--project UUID...]
                                        [--subscription UUID[:TYPE,...]...]
                                        [--consumer-id ID] [--json]
  taskmesh-observer admin rotate-token  --consumer-id ID [--json]
  taskmesh-observer admin revoke        --consumer-id ID [--json]
  taskmesh-observer admin allowlist     add|remove --consumer-id ID --project UUID [--json]
  taskmesh-observer admin subscription  add|remove --consumer-id ID --project UUID
                                        [--event-types TYPE,...] [--json]

Common flags:
  --dsn URL            DSN of the observer runtime role
                       (default: $TASKMESH_OBSERVER_DATABASE_DSN)
  --json               print the stable JSON form instead of plain text

Bootstrap and subscription flags:
  --project UUID       a project of the explicit allowlist; repeatable
  --subscription SPEC  add UUID or UUID:review_ready,failed; repeatable
  --event-types LIST   comma separated types for "subscription add"
                       (default: review_ready,failed,blocked,cancelled)
  --consumer-id ID     an existing consumer; optional for bootstrap

Only bootstrap and rotate-token print a raw token, exactly once. The token is
never stored in plaintext and never written to logs.
`

// stringList collects a repeatable flag value.
type stringList []string

func (s *stringList) String() string { return strings.Join(*s, ",") }

func (s *stringList) Set(value string) error {
	*s = append(*s, value)
	return nil
}

// runAdmin executes an administrative subcommand.
func runAdmin(args []string, out io.Writer) error {
	if len(args) == 0 {
		fmt.Fprint(os.Stderr, adminUsage)
		return errors.New("an admin command is required")
	}

	command := args[0]
	if command == "help" || command == "-h" || command == "--help" {
		fmt.Fprint(out, adminUsage)
		return nil
	}
	switch command {
	case "bootstrap", "rotate-token", "revoke", "allowlist", "subscription":
	default:
		fmt.Fprint(os.Stderr, adminUsage)
		return fmt.Errorf("unknown admin command %q", command)
	}

	flags := flag.NewFlagSet("taskmesh-observer admin "+command, flag.ContinueOnError)
	flags.SetOutput(os.Stderr)
	flags.Usage = func() { fmt.Fprint(os.Stderr, adminUsage) }

	dsn := flags.String("dsn", "", "DSN of the observer runtime role")
	asJSON := flags.Bool("json", false, "print the stable JSON form")
	consumerID := flags.String("consumer-id", "", "consumer identifier")
	name := flags.String("name", "", "consumer display name")
	projects := &stringList{}
	subscriptions := &stringList{}
	flags.Var(projects, "project", "project UUID; repeatable")
	flags.Var(subscriptions, "subscription", "subscription spec UUID[:types]; repeatable")
	eventTypes := flags.String("event-types", "",
		"comma separated event types for subscription add")

	if err := flags.Parse(adminArgs(args)); err != nil {
		return err
	}

	cfg, err := loadAdminConfig(*dsn)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	pool, err := postgres.Connect(ctx, postgres.Config{
		DSN:             cfg.Database.DSN,
		ApplicationName: "taskmesh-observer-admin",
	})
	if err != nil {
		return err
	}
	defer pool.Close()

	logger := logging.NewLogger(cfg.Logging.Level, cfg.Logging.Format, os.Stderr)
	store := observerauth.NewStore(pool).WithLogger(logger)

	switch command {
	case "bootstrap":
		return adminBootstrap(ctx, out, store, *consumerID, *name, projects, subscriptions, *asJSON)
	case "rotate-token":
		return adminRotateToken(ctx, out, store, *consumerID, *asJSON)
	case "revoke":
		return adminRevoke(ctx, out, store, *consumerID, *asJSON)
	case "allowlist":
		return adminAllowlist(ctx, out, store, flags.Args(), *consumerID, projects, *asJSON)
	case "subscription":
		return adminSubscription(ctx, out, store, flags.Args(), *consumerID, projects,
			*eventTypes, *asJSON)
	default:
		fmt.Fprint(os.Stderr, adminUsage)
		return fmt.Errorf("unknown admin command %q", command)
	}
}

// adminArgs moves the add/remove subcommand of allowlist and subscription
// behind the flags. The flag package stops parsing at the first non-flag
// argument, so the canonical form
//
//	admin allowlist add --consumer-id ID ...
//
// is rewritten to
//
//	admin allowlist --consumer-id ID ... add
//
// before flag.Parse runs. Only this canonical order is supported: the
// subcommand must directly follow the group name.
func adminArgs(args []string) []string {
	if len(args) < 2 {
		return args[1:]
	}
	if args[0] != "allowlist" && args[0] != "subscription" {
		return args[1:]
	}
	return append(append([]string{}, args[2:]...), args[1])
}

// loadAdminConfig resolves the admin configuration. The admin secret MUST
// come from the environment, never from a flag.
func loadAdminConfig(dsn string) (config.Config, error) {
	return config.LoadFrom(config.ModeAdmin, func(name string) (string, bool) {
		if name == "TASKMESH_OBSERVER_DATABASE_DSN" && strings.TrimSpace(dsn) != "" {
			return dsn, true
		}
		return os.LookupEnv(name)
	})
}

// adminOutput is the stable JSON form of every admin command.
type adminOutput struct {
	Command           string           `json:"command"`
	ConsumerID        string           `json:"consumer_id,omitempty"`
	DisplayName       string           `json:"display_name,omitempty"`
	ProjectAllowlist  []string         `json:"project_allowlist,omitempty"`
	Subscriptions     []subscriptionJS `json:"subscriptions,omitempty"`
	Token             string           `json:"token,omitempty"`
	ExpiredDeliveries int              `json:"expired_deliveries,omitempty"`
	Projects          []string         `json:"projects,omitempty"`
	ProjectID         string           `json:"project_id,omitempty"`
	Removed           bool             `json:"removed,omitempty"`
	Operation         string           `json:"operation,omitempty"`
}

// subscriptionJS is the stable JSON form of a subscription.
type subscriptionJS struct {
	ProjectID  string   `json:"project_id"`
	EventTypes []string `json:"event_types"`
	Enabled    bool     `json:"enabled"`
}

func (s subscriptionJS) String() string {
	return s.ProjectID + "[" + strings.Join(s.EventTypes, ",") + "]"
}

func writeAdminOutput(out io.Writer, asJSON bool, payload adminOutput, plain func(io.Writer)) error {
	if !asJSON {
		plain(out)
		return nil
	}
	encoded, err := json.MarshalIndent(payload, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintln(out, string(encoded))
	return err
}

func adminBootstrap(ctx context.Context, out io.Writer, store *observerauth.Store,
	consumerID, name string, projects, subscriptions *stringList, asJSON bool) error {

	if strings.TrimSpace(name) == "" {
		return errors.New("--name is required")
	}
	allowlist, err := parseProjects(*projects)
	if err != nil {
		return err
	}
	if len(allowlist) == 0 {
		return errors.New("at least one --project is required")
	}
	subscriptionOptions, err := parseSubscriptionSpecs(*subscriptions)
	if err != nil {
		return err
	}

	result, err := store.Bootstrap(ctx, observerauth.BootstrapOptions{
		ConsumerID:    consumerID,
		DisplayName:   name,
		Projects:      allowlist,
		Subscriptions: subscriptionOptions,
	})
	if err != nil {
		return err
	}

	payload := adminOutput{
		Command:          "bootstrap",
		ConsumerID:       result.Consumer.ID,
		DisplayName:      result.Consumer.DisplayName,
		ProjectAllowlist: projectStrings(result.Consumer.ProjectAllowlist),
		Token:            result.Token,
	}
	for _, subscription := range result.Subscriptions {
		payload.Subscriptions = append(payload.Subscriptions, subscriptionJS{
			ProjectID:  subscription.ProjectID.String(),
			EventTypes: subscription.EventTypes,
			Enabled:    subscription.Enabled,
		})
	}

	return writeAdminOutput(out, asJSON, payload, func(w io.Writer) {
		fmt.Fprintf(w, "consumer %s (%s) created\n", result.Consumer.ID, result.Consumer.DisplayName)
		fmt.Fprintf(w, "allowlist: %s\n", strings.Join(payload.ProjectAllowlist, ","))
		for _, subscription := range payload.Subscriptions {
			fmt.Fprintf(w, "subscription: %s\n", subscription)
		}
		fmt.Fprintf(w, "token: %s\n", result.Token)
		fmt.Fprintln(w, "store the token now, it is not recoverable")
	})
}

func adminRotateToken(ctx context.Context, out io.Writer, store *observerauth.Store,
	consumerID string, asJSON bool) error {

	if strings.TrimSpace(consumerID) == "" {
		return errors.New("--consumer-id is required")
	}
	token, err := store.RotateToken(ctx, consumerID)
	if err != nil {
		return err
	}

	payload := adminOutput{Command: "rotate-token", ConsumerID: consumerID, Token: token}
	return writeAdminOutput(out, asJSON, payload, func(w io.Writer) {
		fmt.Fprintf(w, "consumer %s: token rotated; the previous token is invalid\n", consumerID)
		fmt.Fprintf(w, "token: %s\n", token)
		fmt.Fprintln(w, "store the token now, it is not recoverable")
	})
}

func adminRevoke(ctx context.Context, out io.Writer, store *observerauth.Store,
	consumerID string, asJSON bool) error {

	if strings.TrimSpace(consumerID) == "" {
		return errors.New("--consumer-id is required")
	}
	expired, err := store.Revoke(ctx, consumerID)
	if err != nil {
		return err
	}

	payload := adminOutput{
		Command:           "revoke",
		ConsumerID:        consumerID,
		ExpiredDeliveries: expired,
	}
	return writeAdminOutput(out, asJSON, payload, func(w io.Writer) {
		fmt.Fprintf(w, "consumer %s revoked; expired deliveries: %d\n", consumerID, expired)
	})
}

func adminAllowlist(ctx context.Context, out io.Writer, store *observerauth.Store,
	args []string, consumerID string, projects *stringList, asJSON bool) error {

	operation, err := subcommand(args)
	if err != nil {
		return err
	}
	if strings.TrimSpace(consumerID) == "" {
		return errors.New("--consumer-id is required")
	}
	projectIDs, err := parseProjects(*projects)
	if err != nil {
		return err
	}
	if len(projectIDs) == 0 {
		return errors.New("at least one --project is required")
	}

	for _, projectID := range projectIDs {
		switch operation {
		case "add":
			err = store.AddProject(ctx, consumerID, projectID)
		case "remove":
			err = store.RemoveProject(ctx, consumerID, projectID)
		default:
			return fmt.Errorf("unknown allowlist command %q", operation)
		}
		if err != nil {
			return err
		}
	}

	payload := adminOutput{
		Command:          "allowlist",
		Operation:        operation,
		ConsumerID:       consumerID,
		ProjectAllowlist: projectStrings(projectIDs),
	}
	return writeAdminOutput(out, asJSON, payload, func(w io.Writer) {
		fmt.Fprintf(w, "allowlist %s for consumer %s: %s\n", operation, consumerID,
			strings.Join(payload.ProjectAllowlist, ","))
	})
}

func adminSubscription(ctx context.Context, out io.Writer, store *observerauth.Store,
	args []string, consumerID string, projects *stringList, eventTypes string, asJSON bool) error {

	operation, err := subcommand(args)
	if err != nil {
		return err
	}
	if strings.TrimSpace(consumerID) == "" {
		return errors.New("--consumer-id is required")
	}
	projectIDs, err := parseProjects(*projects)
	if err != nil {
		return err
	}
	if len(projectIDs) == 0 {
		return errors.New("at least one --project is required")
	}

	types := splitList(eventTypes)
	if len(types) == 0 {
		types = observerauth.DefaultEventTypes
	}

	for _, projectID := range projectIDs {
		switch operation {
		case "add":
			err = store.AddSubscription(ctx, consumerID, projectID, types)
		case "remove":
			err = store.RemoveSubscription(ctx, consumerID, projectID)
		default:
			return fmt.Errorf("unknown subscription command %q", operation)
		}
		if err != nil {
			return err
		}
	}

	payload := adminOutput{
		Command:    "subscription",
		Operation:  operation,
		ConsumerID: consumerID,
	}
	if operation == "remove" {
		// A removed subscription has no event set or enabled flag to show:
		// report the explicit removal result instead.
		payload.Removed = true
		if len(projectIDs) == 1 {
			payload.ProjectID = projectIDs[0].String()
		} else {
			payload.Projects = projectStrings(projectIDs)
		}
		return writeAdminOutput(out, asJSON, payload, func(w io.Writer) {
			if payload.ProjectID != "" {
				fmt.Fprintf(w, "subscription removed for consumer %s: %s\n", consumerID,
					payload.ProjectID)
				return
			}
			fmt.Fprintf(w, "subscription removed for consumer %s: %s\n", consumerID,
				strings.Join(payload.Projects, ","))
		})
	}

	payload.Projects = projectStrings(projectIDs)
	for _, projectID := range projectIDs {
		payload.Subscriptions = append(payload.Subscriptions, subscriptionJS{
			ProjectID:  projectID.String(),
			EventTypes: types,
			Enabled:    true,
		})
	}
	return writeAdminOutput(out, asJSON, payload, func(w io.Writer) {
		fmt.Fprintf(w, "subscription %s for consumer %s: %s\n", operation, consumerID,
			strings.Join(payload.Projects, ","))
	})
}

func subcommand(args []string) (string, error) {
	if len(args) != 1 {
		return "", errors.New("exactly one of add or remove is required")
	}
	switch args[0] {
	case "add", "remove":
		return args[0], nil
	default:
		return "", fmt.Errorf("unknown command %q, want add or remove", args[0])
	}
}

func parseProjects(values []string) ([]uuid.UUID, error) {
	out := make([]uuid.UUID, 0, len(values))
	for _, value := range values {
		projectID, err := uuid.Parse(strings.TrimSpace(value))
		if err != nil {
			return nil, fmt.Errorf("invalid project UUID %q: %w", value, err)
		}
		out = append(out, projectID)
	}
	return out, nil
}

func parseSubscriptionSpecs(values []string) ([]observerauth.SubscriptionOptions, error) {
	out := make([]observerauth.SubscriptionOptions, 0, len(values))
	for _, value := range values {
		parts := strings.SplitN(value, ":", 2)
		projectID, err := uuid.Parse(strings.TrimSpace(parts[0]))
		if err != nil {
			return nil, fmt.Errorf("invalid subscription project UUID %q: %w", parts[0], err)
		}
		types := observerauth.DefaultEventTypes
		if len(parts) == 2 {
			types = splitList(parts[1])
		}
		out = append(out, observerauth.SubscriptionOptions{
			ProjectID:  projectID,
			EventTypes: types,
		})
	}
	return out, nil
}

func projectStrings(projects []uuid.UUID) []string {
	out := make([]string, 0, len(projects))
	for _, project := range projects {
		out = append(out, project.String())
	}
	return out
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
