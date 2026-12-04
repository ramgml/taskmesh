// Package buildinfo exposes build metadata shared by all TaskMesh binaries.
package buildinfo

import (
	"fmt"
	"runtime"
)

// These values are overridden at link time via -ldflags -X.
var (
	// Version is the semantic version of the build.
	Version = "v0.1.0-dev"
	// Commit is the git revision the binary was built from.
	Commit = "unknown"
	// Date is the build timestamp in RFC3339 format.
	Date = "unknown"
)

// Info describes a build of a TaskMesh binary.
type Info struct {
	Version   string `json:"version"`
	Commit    string `json:"commit"`
	Date      string `json:"date"`
	GoVersion string `json:"go_version"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
}

// Current returns build metadata for the running binary.
func Current() Info {
	return Info{
		Version:   Version,
		Commit:    Commit,
		Date:      Date,
		GoVersion: runtime.Version(),
		OS:        runtime.GOOS,
		Arch:      runtime.GOARCH,
	}
}

// String renders a single-line human readable description.
func (i Info) String() string {
	return fmt.Sprintf("%s (commit %s, built %s, %s, %s/%s)",
		i.Version, i.Commit, i.Date, i.GoVersion, i.OS, i.Arch)
}
