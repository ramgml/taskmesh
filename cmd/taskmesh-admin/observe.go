package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/taskmesh/taskmesh/internal/admin"
	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	"github.com/taskmesh/taskmesh/internal/store/postgres/eventstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/runstore"
	"github.com/taskmesh/taskmesh/internal/store/postgres/taskstore"
)

// taskRow is the row of the table of the tasks.
type taskRow struct {
	ID          string    `json:"id"`
	Title       string    `json:"title"`
	Status      string    `json:"status"`
	Policy      string    `json:"execution_policy"`
	Failed      int       `json:"failed_attempts"`
	Max         int       `json:"max_attempts"`
	RunID       string    `json:"run_id,omitempty"`
	LeaseEndsIn string    `json:"lease_ends_in,omitempty"`
	UpdatedAt   time.Time `json:"updated_at"`
}

// listTasks prints the tasks of a project with their state. It is the
// answer to the question "what is going on with the tasks".
func listTasks(ctx context.Context, out io.Writer, pool *pgxpool.Pool,
	service *admin.Service, project, statuses string, limit int, asJSON bool) error {

	if limit <= 0 || limit > 500 {
		limit = 50
	}
	filter := taskstore.ListFilter{Limit: limit}
	if project != "" {
		projectID, err := projectIDByName(ctx, service, project)
		if err != nil {
			return err
		}
		filter.ProjectID = projectID
	}
	for _, status := range strings.Split(statuses, ",") {
		status = strings.TrimSpace(status)
		if status == "" {
			continue
		}
		filter.Statuses = append(filter.Statuses, domain.TaskStatus(status))
	}

	tasks, _, err := taskstore.NewRepository(pool).List(ctx, filter)
	if err != nil {
		return err
	}

	runs := map[domain.RunID]domain.Run{}
	for _, task := range tasks {
		if task.CurrentRunID == nil {
			continue
		}
		run, err := runstore.NewRepository(pool).Get(ctx, *task.CurrentRunID)
		if err != nil {
			continue
		}
		runs[*task.CurrentRunID] = run
	}

	rows := make([]taskRow, 0, len(tasks))
	for _, task := range tasks {
		row := taskRow{
			ID:        string(task.ID),
			Title:     task.Title,
			Status:    string(task.Status),
			Policy:    string(task.ExecutionPolicy),
			Failed:    task.FailedAttempts,
			Max:       task.MaxAttempts,
			UpdatedAt: task.UpdatedAt,
		}
		if task.CurrentRunID != nil {
			row.RunID = string(*task.CurrentRunID)
			if run, ok := runs[*task.CurrentRunID]; ok {
				row.LeaseEndsIn = humanDuration(time.Until(run.LeaseExpiresAt))
			}
		}
		rows = append(rows, row)
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].ID < rows[j].ID })

	if asJSON {
		encoded, err := json.MarshalIndent(rows, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(encoded))
		return err
	}

	fmt.Fprintf(out, "%-36s %-9s %-7s %-8s %-12s %s\n",
		"TASK", "STATUS", "POLICY", "ATTEMPTS", "LEASE", "TITLE")
	for _, row := range rows {
		lease := row.LeaseEndsIn
		if lease == "" {
			lease = "-"
		}
		fmt.Fprintf(out, "%-36s %-9s %-7s %d/%-6d %-12s %s\n",
			row.ID, row.Status, row.Policy, row.Failed, row.Max, lease, row.Title)
	}
	return nil
}

// staleRun is a run whose lease has expired: the worker did not confirm its
// life in time, so the task looks stuck.
type staleRun struct {
	TaskID       string        `json:"task_id"`
	RunID        string        `json:"run_id"`
	AgentID      string        `json:"agent_id"`
	Attempt      int           `json:"attempt"`
	StartedAt    time.Time     `json:"started_at"`
	ExpiredFor   time.Duration `json:"expired_for"`
	FencingToken int64         `json:"fencing_token"`
}

// listStale prints the runs with an expired lease. Such a task is not
// necessarily broken: the server takes the task over when a worker claims it
// again. A long living stale run means that the worker is gone.
func listStale(ctx context.Context, out io.Writer, pool *pgxpool.Pool, limit int,
	asJSON bool) error {

	if limit <= 0 || limit > 500 {
		limit = 50
	}
	runs, err := runstore.NewRepository(pool).ExpiredActiveRuns(ctx, limit)
	if err != nil {
		return err
	}

	rows := make([]staleRun, 0, len(runs))
	for _, run := range runs {
		rows = append(rows, staleRun{
			TaskID:       string(run.TaskID),
			RunID:        string(run.ID),
			AgentID:      string(run.AgentID),
			Attempt:      run.Attempt,
			StartedAt:    run.StartedAt,
			ExpiredFor:   time.Since(run.LeaseExpiresAt).Truncate(time.Second),
			FencingToken: int64(run.FencingToken),
		})
	}
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].StartedAt.Before(rows[j].StartedAt) })

	if asJSON {
		encoded, err := json.MarshalIndent(rows, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(encoded))
		return err
	}

	if len(rows) == 0 {
		fmt.Fprintln(out, "no run has an expired lease")
		return nil
	}
	fmt.Fprintf(out, "%-36s %-36s %-6s %-12s %s\n",
		"TASK", "RUN", "ATTEMPT", "EXPIRED", "AGENT")
	for _, row := range rows {
		fmt.Fprintf(out, "%-36s %-36s %-6d %-12s %s\n",
			row.TaskID, row.RunID, row.Attempt, humanDuration(row.ExpiredFor), row.AgentID)
	}
	return nil
}

// listEvents prints the events of a task: they show what the task did.
func listEvents(ctx context.Context, out io.Writer, pool *pgxpool.Pool, taskID string,
	limit int, asJSON bool) error {

	if limit <= 0 || limit > eventstore.MaxLimit {
		limit = 50
	}
	id := domain.TaskID(taskID)
	events, err := eventstore.NewRepository(pool).List(ctx, eventstore.Filter{
		TaskID: &id,
		Limit:  limit,
	})
	if err != nil {
		return err
	}
	sort.SliceStable(events, func(i, j int) bool { return events[i].Cursor < events[j].Cursor })

	if asJSON {
		encoded, err := json.MarshalIndent(events, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(encoded))
		return err
	}

	if len(events) == 0 {
		fmt.Fprintf(out, "the task %s has no events\n", taskID)
		return nil
	}
	for _, event := range events {
		fmt.Fprintf(out, "%s  %-22s %s\n",
			event.CreatedAt.UTC().Format("2006-01-02 15:04:05"),
			event.Type, eventSummary(event))
	}
	return nil
}

// eventSummary is a short description of the payload of an event.
func eventSummary(event eventstore.Event) string {
	if len(event.Data) == 0 {
		return ""
	}
	parts := make([]string, 0, 4)
	for _, key := range []string{"outcome", "reason", "summary", "title", "message", "type"} {
		value, ok := event.Data[key]
		if !ok {
			continue
		}
		text := fmt.Sprintf("%v", value)
		if len(text) > 120 {
			text = text[:120] + "..."
		}
		parts = append(parts, fmt.Sprintf("%s=%s", key, text))
	}
	return strings.Join(parts, " ")
}

// requeueTask returns a task to the queue. The command acts on behalf of an
// agent of the project: the agent needs the administration scope.
func requeueTask(ctx context.Context, out io.Writer, pool *pgxpool.Pool,
	service *admin.Service, project, agentName, taskID, reason, requestKey string,
	additionalAttempts int, asJSON bool) error {

	if project == "" {
		return errors.New("--project is required")
	}
	if taskID == "" {
		return errors.New("the identifier of the task is required")
	}
	principal, err := operatorPrincipal(ctx, service, project, agentName)
	if err != nil {
		return err
	}
	task, err := commands.NewService(pool).Requeue(ctx, principal, commands.RequeueRequest{
		TaskID:             domain.TaskID(taskID),
		AdditionalAttempts: additionalAttempts,
		Reason:             reason,
		RequestKey:         domain.RequestKey(requestKey),
	})
	if err != nil {
		return err
	}
	if asJSON {
		encoded, err := json.MarshalIndent(task, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(encoded))
		return err
	}
	fmt.Fprintf(out, "the task %s is back in the queue with the status %s and the budget %d/%d\n",
		task.ID, task.Status, task.FailedAttempts, task.MaxAttempts)
	return nil
}

// cancelTask cancels a task with its current run. It is the way to release a
// task whose worker is gone: the run is closed and the locks are released.
func cancelTask(ctx context.Context, out io.Writer, pool *pgxpool.Pool,
	service *admin.Service, project, agentName, taskID, reason, requestKey string,
	asJSON bool) error {

	if project == "" {
		return errors.New("--project is required")
	}
	if taskID == "" {
		return errors.New("the identifier of the task is required")
	}
	principal, err := operatorPrincipal(ctx, service, project, agentName)
	if err != nil {
		return err
	}
	task, err := commands.NewService(pool).Cancel(ctx, principal, commands.CancelRequest{
		TaskID:     domain.TaskID(taskID),
		Reason:     reason,
		RequestKey: domain.RequestKey(requestKey),
	})
	if err != nil {
		return err
	}
	if asJSON {
		encoded, err := json.MarshalIndent(task, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(encoded))
		return err
	}
	fmt.Fprintf(out, "the task %s is cancelled with the status %s\n", task.ID, task.Status)
	return nil
}

// resolveGitProfile finds the Git remote profile of a project by its
// identifier or by its name: the operator works with names.
func resolveGitProfile(ctx context.Context, service *admin.Service, project,
	value string) (domain.GitProfileID, error) {

	trimmed := strings.TrimSpace(value)
	if _, err := uuid.Parse(trimmed); err == nil {
		return domain.GitProfileID(trimmed), nil
	}

	projects, err := service.Projects(ctx)
	if err != nil {
		return "", err
	}
	for _, item := range projects {
		if item.Name != project {
			continue
		}
		profiles, err := service.GitProfiles(ctx, item.ID)
		if err != nil {
			return "", err
		}
		for _, profile := range profiles {
			if profile.Name == trimmed {
				return profile.ID, nil
			}
		}
		return "", fmt.Errorf("the Git profile %q of the project %q is not found",
			trimmed, project)
	}
	return "", fmt.Errorf("the project %q is not found", project)
}

// createTask puts a task into the queue of a project.
func createTask(ctx context.Context, out io.Writer, pool *pgxpool.Pool,
	service *admin.Service, project, agentName, title, instructions, criteria,
	policy, reviewPolicy, capabilities, dependsOn, requestKey string, maxAttempts, priority int,
	gitProfile, baseCommit string, asJSON bool) error {

	if project == "" {
		return errors.New("--project is required")
	}
	if strings.TrimSpace(title) == "" {
		return errors.New("--title is required")
	}
	review, err := parseReviewPolicy(reviewPolicy)
	if err != nil {
		return err
	}
	principal, err := operatorPrincipal(ctx, service, project, agentName, domain.ScopeTasksCreate)
	if err != nil {
		return err
	}
	request := tasks.CreateRequest{
		Title:                title,
		Instructions:         instructions,
		AcceptanceCriteria:   splitList(criteria),
		ExecutionPolicy:      domain.ExecutionPolicy(policy),
		ReviewPolicy:         review,
		RequiredCapabilities: parseCapabilities(capabilities),
		MaxAttempts:          maxAttempts,
		Priority:             priority,
		RequestKey:           domain.RequestKey(requestKey),
		BaseCommit:           baseCommit,
	}
	if strings.TrimSpace(gitProfile) != "" {
		profile, err := resolveGitProfile(ctx, service, project, gitProfile)
		if err != nil {
			return err
		}
		request.GitProfileID = &profile
	}
	for _, value := range splitList(dependsOn) {
		request.DependsOn = append(request.DependsOn, domain.TaskID(value))
	}
	task, err := tasks.NewService(pool).Create(ctx, principal, request)
	if err != nil {
		return err
	}
	if asJSON {
		encoded, err := json.MarshalIndent(task, "", "  ")
		if err != nil {
			return err
		}
		_, err = fmt.Fprintln(out, string(encoded))
		return err
	}
	fmt.Fprintf(out, "the task %s is created with the status %s\n", task.ID, task.Status)
	return nil
}

// parseReviewPolicy validates the --review-policy flag. An empty value keeps
// the default: a successful run does not require a review.
func parseReviewPolicy(value string) (domain.ReviewPolicy, error) {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return domain.ReviewPolicyNone, nil
	}
	policy := domain.ReviewPolicy(trimmed)
	if !policy.Valid() {
		return "", fmt.Errorf("unknown review policy %q: the allowed values are none and required", value)
	}
	return policy, nil
}

// operatorPrincipal builds the principal of an agent of the project. The
// administrative commands act on behalf of that agent.
func operatorPrincipal(ctx context.Context, service *admin.Service, project,
	agentName string, need ...domain.Scope) (*auth.Principal, error) {

	projectID, err := projectIDByName(ctx, service, project)
	if err != nil {
		return nil, err
	}
	agents, err := service.Agents(ctx, projectID)
	if err != nil {
		return nil, err
	}
	if len(agents) == 0 {
		return nil, fmt.Errorf("the project %s has no agent", project)
	}
	// The command acts on behalf of an agent of the project: the agent has
	// to hold the scope of the command.
	scopes := []domain.Scope{domain.ScopeAdministration, domain.ScopeTasksExecute}
	for _, scope := range need {
		scopes = append(scopes, scope)
	}
	holds := func(candidate domain.Agent) bool {
		for _, scope := range need {
			found := false
			for _, held := range candidate.Scopes {
				if held == scope {
					found = true
					break
				}
			}
			if !found {
				return false
			}
		}
		return true
	}
	chosen := agents[0]
	if agentName != "" {
		found := false
		for _, candidate := range agents {
			if candidate.Name == agentName {
				chosen = candidate
				found = true
				break
			}
		}
		if !found {
			return nil, fmt.Errorf("the project %s has no agent %s", project, agentName)
		}
		if !holds(chosen) {
			return nil, fmt.Errorf("the agent %s has no scope %s", agentName, scopeNames(need))
		}
	} else {
		for _, candidate := range agents {
			if holds(candidate) {
				chosen = candidate
				break
			}
		}
		if !holds(chosen) {
			return nil, fmt.Errorf("no agent of the project %s has the scope %s",
				project, scopeNames(need))
		}
	}
	return &auth.Principal{
		AgentID:      chosen.ID,
		ProjectID:    projectID,
		Name:         chosen.Name,
		Scopes:       scopes,
		Capabilities: chosen.Capabilities,
	}, nil
}

// scopeNames renders the scopes for a message.
func scopeNames(scopes []domain.Scope) string {
	names := make([]string, 0, len(scopes))
	for _, scope := range scopes {
		names = append(names, string(scope))
	}
	return strings.Join(names, ", ")
}

// humanDuration renders a duration in a short human readable form.
func humanDuration(d time.Duration) string {
	if d < 0 {
		d = -d
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh%dm", int(d.Hours()), int(d.Minutes())%60)
	default:
		return fmt.Sprintf("%dd", int(d.Hours())/24)
	}
}
