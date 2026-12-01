// Command taskmesh-admin is the administrative CLI for TaskMesh.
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

	fmt.Fprintln(os.Stderr, "taskmesh-admin: administrative commands are not implemented yet (see docs/IMPLEMENTATION_PLAN.md, IMP-201).")
	os.Exit(1)
}
