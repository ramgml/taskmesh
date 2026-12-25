// Command agentctl is a generic, harness-neutral CLI for the TaskMesh REST
// API: task lifecycle and artifacts over https://host/v1/... It launches no
// harness and knows no IDE, runner or workspace implementation (proposal §1).
package main

import (
	"fmt"
	"os"

	"github.com/taskmesh/taskmesh/internal/buildinfo"
)

func main() {
	a := &app{
		stdout:      os.Stdout,
		stderr:      os.Stderr,
		getenv:      os.Getenv,
		stdoutIsTTY: isTerminalStdout(),
	}
	args := os.Args[1:]
	// --help must work even before any configuration exists; execute
	// handles it before touching URL or token.
	os.Exit(a.execute(args))
}

func versionString() string {
	return fmt.Sprintf("agentctl %s", buildinfo.Current().String())
}
