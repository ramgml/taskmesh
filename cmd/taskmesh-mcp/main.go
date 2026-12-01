// Command taskmesh-mcp is the universal stdio MCP client for TaskMesh.
//
// It is a transport client only: it never launches or controls a harness.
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

	fmt.Fprintln(os.Stderr, "taskmesh-mcp: stdio transport is not implemented yet (see docs/IMPLEMENTATION_PLAN.md, IMP-505).")
	os.Exit(1)
}
