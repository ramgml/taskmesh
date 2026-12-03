package githandoff_test

import (
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/githandoff"
)

// TestRemoteHostReadsTheHostOfARemote checks that the host of a remote is
// read from every form of a Git address: a host is what the allowlist of a
// profile is built of.
func TestRemoteHostReadsTheHostOfARemote(t *testing.T) {
	cases := map[string]string{
		"https://git.sourcecraft.dev/ram56/taskmesh-results.git": "git.sourcecraft.dev",
		"https://ram56@git.sourcecraft.dev/ram56/repo.git":       "git.sourcecraft.dev",
		"ssh://git@ssh.sourcecraft.dev/ram56/repo.git":           "ssh.sourcecraft.dev",
		"git@github.com:owner/repo.git":                          "github.com",
		"git://github.com/owner/repo.git":                        "github.com",
		"file:///srv/repo.git":                                   "",
		"/srv/local/repo.git":                                    "",
	}
	for remote, want := range cases {
		if got := githandoff.RemoteHost(remote); got != want {
			t.Fatalf("the host of %q is %q, want %q", remote, got, want)
		}
	}
}

// TestHostAllowedAcceptsTheHostsOfTheProfile checks that only the hosts of
// the allowlist of the profile are allowed, and that a local remote is
// allowed always.
func TestHostAllowedAcceptsTheHostsOfTheProfile(t *testing.T) {
	profile := domain.GitProfile{
		AllowedHosts: []string{"github.com", "git.sourcecraft.dev"},
	}
	allowed := []string{
		"https://github.com/owner/repo.git",
		"ssh://git@git.sourcecraft.dev/owner/repo.git",
		"file:///srv/repo.git",
	}
	for _, remote := range allowed {
		if !githandoff.HostAllowed(profile, remote) {
			t.Fatalf("the remote %q must be allowed", remote)
		}
	}
	forbidden := []string{
		"https://evil.example.com/owner/repo.git",
		"git@gitlab.com:owner/repo.git",
	}
	for _, remote := range forbidden {
		if githandoff.HostAllowed(profile, remote) {
			t.Fatalf("the remote %q must not be allowed", remote)
		}
	}
}
