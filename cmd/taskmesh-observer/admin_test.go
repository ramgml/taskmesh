package main

import (
	"bytes"
	"io"
	"strings"
	"testing"

	"github.com/google/uuid"

	observerauth "github.com/taskmesh/taskmesh/internal/observer/auth"
)

func TestAdminArgsMovesSubcommand(t *testing.T) {
	got := adminArgs([]string{"allowlist", "add", "--consumer-id", "cns", "--project", uuid.Nil.String()})
	want := []string{"--consumer-id", "cns", "--project", uuid.Nil.String(), "add"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("adminArgs = %v, want %v", got, want)
	}

	got = adminArgs([]string{"bootstrap", "--name", "consumer"})
	want = []string{"--name", "consumer"}
	if strings.Join(got, " ") != strings.Join(want, " ") {
		t.Fatalf("adminArgs(bootstrap) = %v, want %v", got, want)
	}
}

func TestParseProjects(t *testing.T) {
	first := uuid.New()
	second := uuid.New()

	projects, err := parseProjects([]string{first.String(), " " + second.String() + " "})
	if err != nil {
		t.Fatalf("parseProjects: %v", err)
	}
	if len(projects) != 2 || projects[0] != first || projects[1] != second {
		t.Fatalf("projects = %v", projects)
	}

	if _, err := parseProjects([]string{"not-a-uuid"}); err == nil {
		t.Fatal("parseProjects accepted an invalid UUID")
	}
}

func TestParseSubscriptionSpecs(t *testing.T) {
	project := uuid.New()
	specs, err := parseSubscriptionSpecs([]string{project.String() + ":review_ready,done"})
	if err != nil {
		t.Fatalf("parseSubscriptionSpecs: %v", err)
	}
	if len(specs) != 1 || specs[0].ProjectID != project {
		t.Fatalf("specs = %+v", specs)
	}
	if strings.Join(specs[0].EventTypes, ",") != "review_ready,done" {
		t.Fatalf("event types = %v", specs[0].EventTypes)
	}

	specs, err = parseSubscriptionSpecs([]string{project.String()})
	if err != nil {
		t.Fatalf("parseSubscriptionSpecs without types: %v", err)
	}
	if strings.Join(specs[0].EventTypes, ",") != strings.Join(observerauth.DefaultEventTypes, ",") {
		t.Fatalf("default event types = %v", specs[0].EventTypes)
	}
}

func TestSubcommand(t *testing.T) {
	for _, value := range []string{"add", "remove"} {
		got, err := subcommand([]string{value})
		if err != nil || got != value {
			t.Fatalf("subcommand(%q) = %q, %v", value, got, err)
		}
	}
	if _, err := subcommand(nil); err == nil {
		t.Fatal("subcommand without an argument succeeded")
	}
	if _, err := subcommand([]string{"update"}); err == nil {
		t.Fatal("subcommand with an unknown value succeeded")
	}
}

func TestWriteAdminOutput(t *testing.T) {
	payload := adminOutput{Command: "revoke", ConsumerID: "cns", ExpiredDeliveries: 2}

	var plain bytes.Buffer
	if err := writeAdminOutput(&plain, false, payload, func(w io.Writer) {
		_, _ = w.Write([]byte("plain\n"))
	}); err != nil {
		t.Fatalf("plain output: %v", err)
	}
	if plain.String() != "plain\n" {
		t.Fatalf("plain output = %q", plain.String())
	}

	var structured bytes.Buffer
	if err := writeAdminOutput(&structured, true, payload, func(_ io.Writer) {
		t.Fatal("the plain renderer must not run in JSON mode")
	}); err != nil {
		t.Fatalf("JSON output: %v", err)
	}
	for _, fragment := range []string{`"command": "revoke"`, `"consumer_id": "cns"`, `"expired_deliveries": 2`} {
		if !strings.Contains(structured.String(), fragment) {
			t.Fatalf("JSON output %q does not contain %q", structured.String(), fragment)
		}
	}
}
