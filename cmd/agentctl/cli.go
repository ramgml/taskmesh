// cli.go holds the application state, global flag extraction and the small
// command flag parser. Global flags (--url, --token-file, --timeout,
// --json, --version) are accepted before the namespace, between namespace
// and command, and after the command flags, as proposal §2 requires for
// --json. It does not copy the operator/admin parser of taskmesh-admin.
package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"
)

// app is one CLI invocation. It is created once per run() call, which is
// also the scope of the generated request key: one invocation generates at
// most one automatic key and reuses it for every attempt of its single
// operation.
type app struct {
	stdout        io.Writer
	stderr        io.Writer
	getenv        func(string) string
	stdoutIsTTY   bool
	jsonMode      bool
	token         string // kept only for output scrubbing; never rendered
	client        *restClient
	clientErr     *cliError
	clientReady   bool
	requestKey    string
	requestKeySet bool
	// httpClient, when set by tests, replaces the default transport.
	httpClient *http.Client
}

// globalOpts are the flags accepted at every position.
type globalOpts struct {
	url       string
	tokenFile string
	timeout   time.Duration
	json      bool
	version   bool
	help      bool
}

const defaultTimeout = 30 * time.Second

// parseFlagToken splits "--name=value", "-name=value" and "--name" tokens.
// ok is false for a bare "-" or a token without a leading dash.
func parseFlagToken(tok string) (name, value string, hasValue, ok bool) {
	if len(tok) < 2 || tok[0] != '-' {
		return "", "", false, false
	}
	name = strings.TrimLeft(tok, "-")
	if name == "" {
		return "", "", false, false
	}
	if idx := strings.IndexByte(name, '='); idx >= 0 {
		return name[:idx], name[idx+1:], true, true
	}
	return name, "", false, true
}

// extractGlobals pulls global flags out of argv wherever they appear and
// returns the remaining tokens in order. Command flags are left untouched
// for the command parser, except --token which is forbidden everywhere:
// a bearer token must never travel through argv (proposal §3).
func extractGlobals(args []string) (globalOpts, []string, *cliError) {
	opts := globalOpts{timeout: defaultTimeout}
	var rest []string
	for i := 0; i < len(args); i++ {
		tok := args[i]
		name, value, hasValue, isFlag := parseFlagToken(tok)
		if !isFlag {
			rest = append(rest, tok)
			continue
		}
		switch name {
		case "token":
			return opts, nil, usageError("invalid_flag",
				"--token is not supported: a bearer token must never be passed in argv; "+
					"set %s or use --token-file", envToken)
		case "json", "version", "help", "h":
			b := true
			if hasValue {
				parsed, err := strconv.ParseBool(value)
				if err != nil {
					return opts, nil, usageError("invalid_flag",
						"--%s expects a boolean value, got %q", name, value)
				}
				b = parsed
			}
			switch name {
			case "json":
				opts.json = b
			case "version":
				opts.version = b
			default:
				opts.help = b
			}
		case "url", "token-file", "timeout":
			if !hasValue {
				if i+1 >= len(args) {
					return opts, nil, usageError("invalid_flag", "--%s requires a value", name)
				}
				i++
				value = args[i]
			}
			switch name {
			case "url":
				opts.url = value
			case "token-file":
				opts.tokenFile = value
			case "timeout":
				d, err := time.ParseDuration(value)
				if err != nil {
					return opts, nil, usageError("invalid_flag",
						"--timeout %q is not a duration: %v", value, err)
				}
				opts.timeout = d
			}
		default:
			// A command flag: keep it (and its separate value, handled by
			// the command parser) in order.
			rest = append(rest, tok)
		}
	}
	return opts, rest, nil
}

// restClientFor resolves the URL and token for this invocation and builds
// the client once. Configuration failures are exit 2 (proposal §5).
func (a *app) restClientFor(opts globalOpts) (*restClient, *cliError) {
	if a.clientReady {
		return a.client, a.clientErr
	}
	a.clientReady = true
	rawURL := strings.TrimSpace(opts.url)
	if rawURL == "" {
		rawURL = strings.TrimSpace(a.getenv(envURL))
	}
	base, cerr := normalizeBaseURL(rawURL)
	if cerr != nil {
		a.clientErr = cerr
		return nil, cerr
	}
	token, cerr := resolveToken(opts.tokenFile, a.getenv)
	if cerr != nil {
		a.clientErr = cerr
		return nil, cerr
	}
	a.token = token
	a.client = newRESTClient(base, token, a.httpClient)
	return a.client, nil
}

// resolveRequestKey returns the explicit key when the flag is present, or
// the single generated key of this invocation. Generation failure is a
// local configuration problem (crypto/rand unavailable).
func (a *app) resolveRequestKey(fv *flagValues) (string, *cliError) {
	if fv != nil && fv.has("request-key") {
		key := fv.str("request-key")
		if cerr := validateRequestKey(key); cerr != nil {
			return "", cerr
		}
		a.requestKey = key
		a.requestKeySet = true
		return key, nil
	}
	if a.requestKeySet {
		return a.requestKey, nil
	}
	key, err := generateRequestKey()
	if err != nil {
		return "", configError("request_key_unavailable",
			"cannot generate a request key: %v", err)
	}
	a.requestKey = key
	a.requestKeySet = true
	return key, nil
}

// --- command flag parser -------------------------------------------------

type flagKind int

const (
	kindString flagKind = iota
	kindInt
	kindInt64
	kindBool
	kindList
)

// flagValues is the parsed result for one command.
type flagValues struct {
	specs       map[string]flagKind
	raw         map[string][]string
	present     map[string]bool
	positionals []string
}

// parseCommandFlags parses command flags and positionals in any order.
// Unknown flags, missing values and malformed numbers are usage errors.
func parseCommandFlags(args []string, specs map[string]flagKind) (*flagValues, *cliError) {
	fv := &flagValues{
		specs:   specs,
		raw:     make(map[string][]string),
		present: make(map[string]bool),
	}
	for i := 0; i < len(args); i++ {
		tok := args[i]
		if tok == "--" {
			fv.positionals = append(fv.positionals, args[i+1:]...)
			break
		}
		name, value, hasValue, isFlag := parseFlagToken(tok)
		if !isFlag {
			fv.positionals = append(fv.positionals, tok)
			continue
		}
		kind, known := specs[name]
		if !known {
			return nil, usageError("invalid_flag", "unknown flag --%s for this command", name)
		}
		fv.present[name] = true
		if kind == kindBool {
			b := "true"
			if hasValue {
				b = value
			}
			if _, err := strconv.ParseBool(b); err != nil {
				return nil, usageError("invalid_flag", "--%s expects a boolean value, got %q", name, b)
			}
			fv.raw[name] = append(fv.raw[name], b)
			continue
		}
		if !hasValue {
			if i+1 >= len(args) {
				return nil, usageError("invalid_flag", "--%s requires a value", name)
			}
			i++
			value = args[i]
		}
		fv.raw[name] = append(fv.raw[name], value)
	}
	return fv, nil
}

func (fv *flagValues) has(name string) bool { return fv.present[name] }

// str returns the last value of a scalar flag (standard flag semantics).
func (fv *flagValues) str(name string) string {
	values := fv.raw[name]
	if len(values) == 0 {
		return ""
	}
	return values[len(values)-1]
}

// list returns a repeatable flag flattened; comma splitting is used only
// for identifier and enum lists, never for free text such as acceptance
// criteria.
func (fv *flagValues) list(name string, comma bool) []string {
	return splitListFlag(fv.raw[name], comma)
}

func (fv *flagValues) boolean(name string) bool {
	values := fv.raw[name]
	if len(values) == 0 {
		return false
	}
	b, _ := strconv.ParseBool(values[len(values)-1])
	return b
}

func (fv *flagValues) int64Value(name string) (int64, bool, *cliError) {
	if !fv.has(name) {
		return 0, false, nil
	}
	v, err := strconv.ParseInt(strings.TrimSpace(fv.str(name)), 10, 64)
	if err != nil {
		return 0, false, usageError("invalid_flag", "--%s expects an integer, got %q", name, fv.str(name))
	}
	return v, true, nil
}

func (fv *flagValues) intValue(name string) (int, bool, *cliError) {
	v, ok, err := fv.int64Value(name)
	if err != nil || !ok {
		return 0, ok, err
	}
	return int(v), true, nil
}

// onePositional enforces the single identifier argument of most commands.
func (fv *flagValues) onePositional(what string) (string, *cliError) {
	if len(fv.positionals) == 0 {
		return "", usageError("invalid_flag", "%s is required", what)
	}
	if len(fv.positionals) > 1 {
		return "", usageError("invalid_flag", "unexpected arguments: %s", strings.Join(fv.positionals[1:], " "))
	}
	if strings.TrimSpace(fv.positionals[0]) == "" {
		return "", usageError("invalid_flag", "%s must not be empty", what)
	}
	return fv.positionals[0], nil
}

func (fv *flagValues) noPositional() *cliError {
	if len(fv.positionals) > 0 {
		return usageError("invalid_flag", "unexpected arguments: %s", strings.Join(fv.positionals, " "))
	}
	return nil
}

// requiredString returns a required non-empty scalar flag.
func (fv *flagValues) requiredString(name string) (string, *cliError) {
	if !fv.has(name) || strings.TrimSpace(fv.str(name)) == "" {
		return "", usageError("invalid_flag", "--%s is required", name)
	}
	return fv.str(name), nil
}

// --- usage ---------------------------------------------------------------

const usageText = `agentctl - TaskMesh REST CLI for task lifecycle

Usage:
  agentctl [global flags] tasks <command> [flags]
  agentctl [global flags] artifacts <command> [flags]

Global flags (accepted before or after the subcommand):
  --url URL                 REST origin, e.g. https://taskmesh.example.com
                            (default: env TASKMESH_AGENTCTL_URL; /v1 is appended
                            when the URL has no /v1 suffix)
  --token-file PATH         file with the bearer token (or env
                            TASKMESH_AGENTCTL_TOKEN_FILE); never pass --token
  --timeout DURATION        request timeout (default 30s)
  --json                    machine-readable JSON output
  --version                 print build information and exit

Bearer token sources: env TASKMESH_AGENTCTL_TOKEN or a token file. Setting
both is a configuration error. Mutating commands accept --request-key; when
absent a random key is generated once per invocation (tasks progress uses
--client-event-id instead and sends no request key).

Tasks commands:
  tasks list [--status S[,S...]] [--parent-task-id ID] [--only-subtasks]
             [--limit N] [--cursor C]
  tasks get TASK_ID [--reviews-limit N]
  tasks create --title T [--instructions X] [--acceptance-criterion X]...
             [--depends-on ID]... [--priority N] [--required-capability C]...
             [--execution-policy P] [--review-policy P] [--workspace-mode M]
             [--exclusive-resource R]... [--max-attempts N] [--lease-seconds N]
             [--available-at TIME] [--context-file FILE] [--git-profile-id ID]
             [--base-commit SHA] [--assignment-policy P]
             [--preferred-agent-id ID] [--preferred-until TIME] [--request-key K]
  tasks claim [--task-id ID] [--host-id H --workspace-id W]
              [--client-instance-id ID] [--required-capability C]...
              [--execution-policy P]... [--request-key K]
  tasks heartbeat RUN_ID --fencing-token N [--lease-seconds N] [--request-key K]
  tasks progress RUN_ID --fencing-token N --client-event-id ID
             [--message X] [--data-file FILE] [--renew-lease] [--lease-seconds N]
  tasks complete RUN_ID --fencing-token N [--outcome X] [--summary X]
             [--result-file FILE] [--request-key K]
  tasks fail RUN_ID --fencing-token N --error-code C --message X [--retryable]
             [--salvaged-file FILE] [--request-key K]
  tasks block RUN_ID --fencing-token N [--reason X] [--request-key K]
  tasks release RUN_ID --fencing-token N [--reason X] [--request-key K]
  tasks cancel TASK_ID [--reason X] [--request-key K]
  tasks review TASK_ID --run-id ID --decision approved|changes_requested
             [--task-revision N] [--summary X] [--findings-file FILE]
             [--resolved-finding-id ID]... [--request-key K]
  tasks events [--after N] [--task-id ID] [--run-id ID] [--limit N]
  tasks comments list TASK_ID [--cursor C] [--limit N]
  tasks comments create TASK_ID --body TEXT [--run-id ID]
             [--review-id ID] [--finding-id ID] [--request-key K]

Artifact commands:
  artifacts put RUN_ID --file FILE [--name NAME] [--media-type TYPE]
             [--sha256 HEX] [--fencing-token N] [--request-key K]
  artifacts get ARTIFACT_ID
  artifacts download ARTIFACT_ID [--output FILE]

Exit codes: 0 ok (including claim with no task), 1 usage, 2 config,
3 transport, 4 protocol, 5 server domain rejection, 6 server failure,
7 local file I/O.
`

func printUsage(w io.Writer) {
	_, _ = io.WriteString(w, usageText)
}

// execute is the whole CLI except process wiring: it renders exactly one
// result or one error and returns the exit code.
func (a *app) execute(args []string) int {
	opts, rest, cerr := extractGlobals(args)
	a.jsonMode = opts.json
	if cerr != nil {
		return a.renderError(cerr)
	}
	if opts.help {
		printUsage(a.stdout)
		return exitOK
	}
	if opts.version && len(rest) == 0 {
		fmt.Fprintln(a.stdout, versionString())
		return exitOK
	}
	if opts.timeout <= 0 {
		return a.renderError(usageError("invalid_flag", "--timeout must be positive, got %s", opts.timeout))
	}
	if len(rest) == 0 {
		// Bare --version with a command is ignored above; no command at
		// all is a usage error that renders in the selected mode.
		if opts.version {
			fmt.Fprintln(a.stdout, versionString())
			return exitOK
		}
		return a.renderError(usageError("invalid_flag",
			"a namespace is required: tasks or artifacts (see --help)"))
	}

	ctx, cancel := context.WithTimeout(context.Background(), opts.timeout)
	defer cancel()

	var handlerErr *cliError
	switch rest[0] {
	case "tasks":
		handlerErr = a.runTasks(ctx, opts, rest[1:])
	case "artifacts":
		handlerErr = a.runArtifacts(ctx, opts, rest[1:])
	default:
		handlerErr = usageError("invalid_flag",
			"unknown namespace %q: expected tasks or artifacts", rest[0])
	}
	if handlerErr != nil {
		return a.renderError(handlerErr)
	}
	return exitOK
}

// isTerminalStdout reports whether the process stdout is a character device.
func isTerminalStdout() bool {
	info, err := os.Stdout.Stat()
	if err != nil {
		return false
	}
	return info.Mode()&os.ModeCharDevice != 0
}
