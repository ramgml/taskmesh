package buildinfo_test

import (
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/buildinfo"
)

func TestCurrentHasDefaults(t *testing.T) {
	info := buildinfo.Current()
	if info.Version == "" {
		t.Fatal("Version must not be empty")
	}
	if info.Commit == "" {
		t.Fatal("Commit must not be empty")
	}
	if info.Date == "" {
		t.Fatal("Date must not be empty")
	}
	if !strings.HasPrefix(info.GoVersion, "go") {
		t.Fatalf("GoVersion = %q, want go prefix", info.GoVersion)
	}
	if info.OS == "" || info.Arch == "" {
		t.Fatalf("OS/Arch must be set, got %q/%q", info.OS, info.Arch)
	}
}

func TestStringContainsVersionAndCommit(t *testing.T) {
	info := buildinfo.Info{
		Version:   "v1.2.3",
		Commit:    "abcdef0",
		Date:      "2026-12-01T00:00:00Z",
		GoVersion: "go1.27.4",
		OS:        "linux",
		Arch:      "amd64",
	}
	got := info.String()
	for _, want := range []string{"v1.2.3", "abcdef0", "go1.27.4", "linux", "amd64"} {
		if !strings.Contains(got, want) {
			t.Fatalf("String() = %q, want it to contain %q", got, want)
		}
	}
}
