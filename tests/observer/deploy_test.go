package observer_test

import (
	"os"
	"regexp"
	"strings"
	"testing"
)

func readDeployFile(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile("../../" + name)
	if err != nil {
		t.Fatalf("read %s: %v", name, err)
	}
	return string(data)
}

func nonCommentLines(content string) []string {
	var lines []string
	for _, line := range strings.Split(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") || strings.HasPrefix(trimmed, ";") {
			continue
		}
		lines = append(lines, trimmed)
	}
	return lines
}

// TestObserverSystemdUnitStatic verifies the deployment invariants of the
// systemd unit (DEP-OBS-001, DEP-OBS-002, DEP-OBS-005, DEP-OBS-007).
func TestObserverSystemdUnitStatic(t *testing.T) {
	unit := readDeployFile(t, "deploy/taskmesh-observer.service")

	required := []string{
		"User=taskmesh-observer",
		"Group=taskmesh-observer",
		"EnvironmentFile=/etc/taskmesh/taskmesh-observer.env",
		"ExecStart=/opt/taskmesh/bin/taskmesh-observer serve",
		"Restart=always",
		"RestartSec=5",
		"NoNewPrivileges=true",
		"ProtectSystem=",
		"PrivateTmp=true",
		"ProtectHome=true",
		"After=network-online.target",
		"StateDirectory=taskmesh-observer",
		"StateDirectoryMode=0750",
	}
	for _, want := range required {
		if !strings.Contains(unit, want) {
			t.Errorf("unit is missing %q", want)
		}
	}

	for _, line := range nonCommentLines(unit) {
		if strings.HasPrefix(line, "ExecStart=") && strings.Contains(line, "migrate") {
			t.Errorf("ExecStart must not run migrations: %q", line)
		}
		if strings.Contains(line, "TASKMESH_OBSERVER_ADMIN_SECRET") ||
			strings.Contains(line, "TASKMESH_OBSERVER_DATABASE_DSN") ||
			strings.Contains(line, "TASKMESH_OBSERVER_MIGRATE_DSN") ||
			strings.Contains(line, "postgres://") {
			t.Errorf("unit contains a secret or DSN: %q", line)
		}
	}
	if strings.Contains(unit, "Requires=docker.service") {
		t.Error("unit must not hard-require docker.service")
	}
}

// TestObserverCaddyfileStaticConfiguration is only a static configuration
// check: it verifies the separate HTTPS vhost, the loopback backend, the
// plain HTTP rejection block and the absence of an admin proxy. It does NOT
// prove actual Caddy behavior, TLS termination, ACME challenge handling or
// the real ACC-OBS-021 outcome. The Caddy binary is absent on the test host;
// the actual behavior MUST be verified on the contour during acceptance and
// rollout (caddy validate, certificate issuance, HTTP 403, HTTPS healthz).
func TestObserverCaddyfileStaticConfiguration(t *testing.T) {
	config := readDeployFile(t, "deploy/Caddyfile.observer")

	if !strings.Contains(config, "{$OBSERVER_DOMAIN} {") {
		t.Fatal("HTTPS site address for {$OBSERVER_DOMAIN} is missing")
	}
	if !strings.Contains(config, "reverse_proxy 127.0.0.1:8091") {
		t.Fatal("reverse_proxy to the loopback observer API is missing")
	}
	if !strings.Contains(config, "http://{$OBSERVER_DOMAIN} {") {
		t.Fatal("explicit plain HTTP site block is missing")
	}
	sections := splitCaddyBlocks(config)
	if len(sections) < 2 {
		t.Fatalf("expected at least two site blocks, got %d", len(sections))
	}
	sawHTTPS, sawHTTP := false, false
	for _, section := range sections {
		header := strings.TrimSpace(strings.SplitN(section, "\n", 2)[0])
		if strings.HasPrefix(header, "http://") {
			sawHTTP = true
			if strings.Contains(section, "reverse_proxy") {
				t.Error("plain HTTP block must not proxy to the observer API")
			}
			if !strings.Contains(section, "respond") && !strings.Contains(section, "abort") {
				t.Error("plain HTTP block must explicitly reject requests")
			}
			continue
		}
		if strings.Contains(header, "{$OBSERVER_DOMAIN}") {
			sawHTTPS = true
			if !strings.Contains(section, "reverse_proxy 127.0.0.1:8091") {
				t.Error("HTTPS block does not route to the observer API")
			}
		}
	}
	if !sawHTTPS || !sawHTTP {
		t.Fatalf("missing site blocks: https=%v http=%v", sawHTTPS, sawHTTP)
	}
	for _, line := range nonCommentLines(config) {
		if strings.Contains(line, "reverse_proxy") && strings.Contains(line, "9091") {
			t.Errorf("admin listener must not be proxied: %q", line)
		}
	}
	if !strings.Contains(config, "Strict-Transport-Security") {
		t.Error("HSTS header is missing")
	}
	if !strings.Contains(config, "X-Content-Type-Options") {
		t.Error("X-Content-Type-Options header is missing")
	}
}

func splitCaddyBlocks(config string) []string {
	variable := regexp.MustCompile(`\{\$[A-Z0-9_]+\}`)
	var sections []string
	var current strings.Builder
	depth := 0
	for _, line := range strings.Split(config, "\n") {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "#") {
			continue
		}
		counter := variable.ReplaceAllString(line, "VAR")
		if depth == 0 && strings.Contains(counter, "{") && !strings.HasPrefix(trimmed, "}") {
			if current.Len() > 0 {
				sections = append(sections, current.String())
				current.Reset()
			}
		}
		current.WriteString(line)
		current.WriteString("\n")
		depth += strings.Count(counter, "{") - strings.Count(counter, "}")
		if depth <= 0 {
			depth = 0
			if strings.TrimSpace(current.String()) != "" {
				sections = append(sections, current.String())
				current.Reset()
			}
		}
	}
	if strings.TrimSpace(current.String()) != "" {
		sections = append(sections, current.String())
	}
	return sections
}

// TestObserverEnvExampleStatic is a static check that the runtime env example
// has loopback addresses, no real secrets and no migrator DSN or admin secret.
func TestObserverEnvExampleStatic(t *testing.T) {
	content := readDeployFile(t, "deploy/observer/taskmesh-observer.env.example")

	required := []string{
		"TASKMESH_OBSERVER_HTTP_ADDR=127.0.0.1:8091",
		"TASKMESH_OBSERVER_ADMIN_ADDR=127.0.0.1:9091",
		"TASKMESH_OBSERVER_DATABASE_DSN=postgres://taskmesh_observer:",
		"0600",
	}
	for _, want := range required {
		if !strings.Contains(content, want) {
			t.Errorf("env example is missing %q", want)
		}
	}
	for _, line := range nonCommentLines(content) {
		if strings.Contains(line, "MIGRATE_DSN") {
			t.Errorf("env example must not configure a migrator DSN: %q", line)
		}
		if strings.Contains(line, "ADMIN_SECRET=") {
			t.Errorf("env example must not configure the admin secret: %q", line)
		}
		if strings.Contains(line, "CHANGE_ME") {
			continue
		}
		if strings.Contains(line, "postgres://") && !strings.Contains(line, "127.0.0.1:5432") {
			t.Errorf("env example DSN is not loopback: %q", line)
		}
	}
	if !strings.Contains(content, "CHANGE_ME") && !strings.Contains(content, "<пароль>") {
		t.Error("DSN example has no explicit password placeholder")
	}
}
