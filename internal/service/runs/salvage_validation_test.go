package runs

import (
	"strings"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// gitRun returns a run with a Git handoff.
func gitRun() domain.Run {
	return domain.Run{
		ID:     domain.NewRunID(),
		TaskID: domain.NewTaskID(),
		GitHandoff: &domain.GitHandoff{
			GitProfileID: domain.NewGitProfileID(),
			ResultRef:    "refs/heads/taskmesh/task/run",
			BaseCommit:   strings.Repeat("a", 40),
		},
	}
}

// validSalvage returns a block that matches the handoff of the run.
func validSalvage(run domain.Run) *domain.RunSalvaged {
	bundle := domain.NewArtifactID()
	return &domain.RunSalvaged{
		BaseCommit:       run.GitHandoff.BaseCommit,
		HeadCommit:       strings.Repeat("b", 40),
		ResultRef:        run.GitHandoff.ResultRef,
		Delivery:         domain.GitDeliveryBundle,
		BundleArtifactID: &bundle,
	}
}

// TestSalvageOfRunRejectsABlockOfAnotherRun checks that a salvage is stored
// only when it describes the run that failed (SPEC §26 GIT-011).
func TestSalvageOfRunRejectsABlockOfAnotherRun(t *testing.T) {
	run := gitRun()

	cases := []struct {
		name   string
		run    domain.Run
		mutate func(*domain.RunSalvaged)
	}{
		{
			name:   "the run has no Git handoff",
			run:    domain.Run{ID: domain.NewRunID(), TaskID: domain.NewTaskID()},
			mutate: func(salvaged *domain.RunSalvaged) {},
		},
		{
			name: "another result ref",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				salvaged.ResultRef = "refs/heads/taskmesh/other"
			},
		},
		{
			name: "another base commit",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				salvaged.BaseCommit = strings.Repeat("c", 40)
			},
		},
		{
			name: "a short head commit",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				salvaged.HeadCommit = "abc"
			},
		},
		{
			name: "a head equal to the base",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				salvaged.HeadCommit = salvaged.BaseCommit
			},
		},
		{
			name: "an unknown delivery",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				salvaged.Delivery = "carrier-pigeon"
			},
		},
		{
			name: "a remote delivery with a bundle",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				salvaged.Delivery = domain.GitDeliveryRemote
			},
		},
		{
			name: "a bundle without an artifact",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				salvaged.BundleArtifactID = nil
			},
		},
		{
			name: "a bundle with a broken artifact id",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				id := domain.ArtifactID("not-a-uuid")
				salvaged.BundleArtifactID = &id
			},
		},
		{
			name: "an empty block",
			run:  run,
			mutate: func(salvaged *domain.RunSalvaged) {
				*salvaged = domain.RunSalvaged{}
			},
		},
	}

	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			salvaged := validSalvage(run)
			test.mutate(salvaged)
			if got := salvageOfRun(test.run, salvaged); got != nil {
				t.Fatalf("the block is accepted: %+v", got)
			}
		})
	}
}

// TestSalvageOfRunAcceptsTheWorkOfTheRun checks that a matching block is
// stored.
func TestSalvageOfRunAcceptsTheWorkOfTheRun(t *testing.T) {
	run := gitRun()
	salvaged := validSalvage(run)
	if got := salvageOfRun(run, salvaged); got == nil || got != salvaged {
		t.Fatalf("the block is dropped: %+v", got)
	}
}
