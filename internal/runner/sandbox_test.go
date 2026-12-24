package runner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// TestSandboxKeepsTheDevicesOfTheSandbox checks that the devices of the
// sandbox are mounted after the root of the host.
//
// The other order hides the devices of the sandbox under the read only tree
// of the host: /dev/null belongs to the host, and it cannot be written. The
// agent then loses its tools that need the devices: a bash tool fails with
// "spawn /usr/bin/bash EACCES".
func TestSandboxKeepsTheDevicesOfTheSandbox(t *testing.T) {
	root := t.TempDir()
	workspace := filepath.Join(root, "workspace")
	if err := os.MkdirAll(workspace, 0o755); err != nil {
		t.Fatal(err)
	}
	agent := &Agent{cfg: Config{
		Isolation:        "bubblewrap",
		Executor:         "/opt/taskmesh-runner/executor-pi.sh",
		SandboxMountRoot: filepath.Join(root, "mounts"),
	}}

	command, err := agent.command(t.Context(), workspace, claimResult{
		Run: runPayload{ID: "run-1"},
	})
	if err != nil {
		t.Fatalf("the command of the sandbox is not built: %v", err)
	}
	if len(command.Args) == 0 || command.Args[0] != "bwrap" {
		t.Fatalf("the sandbox has to run under bwrap: %v", command.Args)
	}

	arguments := strings.Join(command.Args, " ")
	rootIndex := strings.Index(arguments, "--ro-bind / /")
	devIndex := strings.Index(arguments, "--dev /dev")
	if rootIndex < 0 || devIndex < 0 {
		t.Fatalf("the sandbox has to mount the root and the devices: %s", arguments)
	}
	if devIndex < rootIndex {
		t.Fatalf("the devices of the sandbox have to be mounted after the root "+
			"of the host: %s", arguments)
	}
	// The shell tool of the executor writes large output to /tmp. A private
	// tmpfs keeps it writable without exposing the host /tmp to the run.
	tmpIndex := strings.Index(arguments, "--tmpfs /tmp")
	if tmpIndex < 0 {
		t.Fatalf("the sandbox has to mount a writable /tmp: %s", arguments)
	}
	if tmpIndex < rootIndex {
		t.Fatalf("the tmpfs of the sandbox has to be mounted after the root "+
			"of the host: %s", arguments)
	}

	// The mount point of the workspace exists before the sandbox starts: a
	// directory cannot be mounted onto itself.
	mountPoint := agent.mountPoint("run-1")
	if _, err := os.Stat(mountPoint); err != nil {
		t.Fatalf("the mount point of the workspace is not created: %v", err)
	}
}
