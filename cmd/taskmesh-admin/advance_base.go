package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/admin"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/commands"
)

// advanceBase moves the base commit of a task to the salvaged head of a
// failed run. The command is the explicit operator path to continue from
// salvaged work without changing ordinary PATCH behavior (SPEC §26 GIT-002).
func advanceBase(ctx context.Context, out io.Writer, pool *pgxpool.Pool,
	service *admin.Service, project, agentName, taskID, runID string,
	expectedRevision int64, requestKey string, skipFetchCheck, dryRun, asJSON bool) error {

	if project == "" {
		return errors.New("--project is required")
	}
	if taskID == "" {
		return errors.New("the task identifier is required")
	}
	if runID == "" {
		return errors.New("--run is required")
	}
	if expectedRevision <= 0 {
		return errors.New("--expected-revision is required and must be positive")
	}
	if requestKey == "" {
		return errors.New("--request-key is required")
	}

	principal, err := operatorPrincipal(ctx, service, project, agentName)
	if err != nil {
		return err
	}
	result, err := commands.NewService(pool).AdvanceBase(ctx, principal, commands.AdvanceBaseRequest{
		TaskID:           domain.TaskID(taskID),
		RunID:            domain.RunID(runID),
		ExpectedRevision: expectedRevision,
		RequestKey:       domain.RequestKey(requestKey),
		SkipFetchCheck:   skipFetchCheck,
		DryRun:           dryRun,
	})
	if err != nil {
		return err
	}

	if asJSON {
		encoded, err := json.MarshalIndent(result, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(encoded))
		return err
	}

	if result.DryRun {
		fmt.Fprintf(out, "dry run: task %s base_commit would change from %s to %s (run %s)\n",
			result.Task.ID, result.OldBaseCommit, result.NewBaseCommit, result.RunID)
		return nil
	}
	fmt.Fprintf(out, "the task %s base_commit advanced from %s to %s (run %s, revision %d)\n",
		result.Task.ID, result.OldBaseCommit, result.NewBaseCommit, result.RunID,
		result.Task.Revision)
	return nil
}
