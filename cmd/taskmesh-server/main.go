// Command taskmesh-server serves the TaskMesh REST/OpenAPI and Remote MCP API.
package main

import (
	"flag"
	"fmt"
	"os"

	"github.com/taskmesh/taskmesh/internal/buildinfo"
)

func main() {
	showVersion := flag.Bool("version", false, "print build information and exit")
	flag.Parse()

	if *showVersion {
		fmt.Println(buildinfo.Current())
		return
	}

	fmt.Fprintln(os.Stderr, "taskmesh-server: HTTP and MCP listeners are not implemented yet (see docs/IMPLEMENTATION_PLAN.md, IMP-401/IMP-501).")
	os.Exit(1)
}
