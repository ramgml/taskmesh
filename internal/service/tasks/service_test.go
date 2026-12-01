//go:build integration

package tasks_test

import (
	"context"
	"testing"

	"github.com/taskmesh/taskmesh/internal/auth"
	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
	pgauth "github.com/taskmesh/taskmesh/internal/store/postgres/auth"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

// fixture is a task service bound to an isolated schema.
type fixture struct {
	service    *tasks.Service
	propagator *tasks.Propagator
	principal  *auth.Principal
	pool       *testkit.Harness
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})
	store := pgauth.NewStore(h.Pool)
	project, err := store.CreateProject(context.Background(), "alpha")
	if err != nil {
		t.Fatalf("CreateProject: %v", err)
	}
	agent, err := store.CreateAgent(context.Background(), domain.Agent{
		ProjectID: project.ID,
		Name:      "worker",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead,
			domain.ScopeTasksCreate,
			domain.ScopeTasksExecute,
		},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
		TokenHash:    "hash",
	})
	if err != nil {
		t.Fatalf("CreateAgent: %v", err)
	}
	principal := &auth.Principal{
		AgentID:   agent.ID,
		ProjectID: project.ID,
		Name:      "worker",
		Scopes: []domain.Scope{
			domain.ScopeTasksRead,
			domain.ScopeTasksCreate,
			domain.ScopeTasksExecute,
		},
		Capabilities: []domain.Capability{domain.CapabilityHTTP},
	}
	return &fixture{
		service:    tasks.NewService(h.Pool),
		propagator: tasks.NewPropagator(h.Pool),
		principal:  principal,
		pool:       h,
	}
}

func TestCreateTaskWithoutDependenciesIsReady(t *testing.T) {
	f := newFixture(t)

	task, err := f.service.Create(context.Background(), f.principal, tasks.CreateRequest{
		Title:        "implement the parser",
		Instructions: "write a parser",
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if task.Status != domain.TaskStatusReady {
		t.Fatalf("status = %q, want ready", task.Status)
	}
	if task.Revision != 1 {
		t.Fatalf("revision = %d, want 1", task.Revision)
	}
	if task.MaxAttempts != tasks.DefaultMaxAttempts {
		t.Fatalf("max attempts = %d", task.MaxAttempts)
	}
	if task.LeaseSeconds != tasks.DefaultLeaseSeconds {
		t.Fatalf("lease seconds = %d", task.LeaseSeconds)
	}
	if task.CreatedBy != f.principal.AgentID {
		t.Fatalf("created by = %s", task.CreatedBy)
	}
}

func TestCreateTaskWithDependencyIsPending(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create dependency: %v", err)
	}

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title:     "second",
		DependsOn: []domain.TaskID{dependency.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	if task.Status != domain.TaskStatusPending {
		t.Fatalf("status = %q, want pending", task.Status)
	}

	dependencies, err := f.service.Dependencies(ctx, f.principal, task.ID)
	if err != nil {
		t.Fatalf("Dependencies: %v", err)
	}
	if len(dependencies) != 1 || dependencies[0] != dependency.ID {
		t.Fatalf("dependencies = %v", dependencies)
	}
}

func TestCreateIsIdempotentByRequestKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	req := tasks.CreateRequest{
		Title:      "only once",
		RequestKey: "key-1",
	}
	first, err := f.service.Create(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	second, err := f.service.Create(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Create replay: %v", err)
	}
	if first.ID != second.ID {
		t.Fatalf("replay created a second task: %s != %s", first.ID, second.ID)
	}

	list, _, err := f.service.List(ctx, f.principal, tasks.ListFilter{})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(list) != 1 {
		t.Fatalf("tasks = %d, want 1", len(list))
	}
}

func TestCreateWithSameRequestKeyAndDifferentPayloadConflicts(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	if _, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "first", RequestKey: "key-1",
	}); err != nil {
		t.Fatalf("Create: %v", err)
	}

	_, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", RequestKey: "key-1",
	})
	if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
	}
}

func TestCreateRejectsInvalidTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	cases := []struct {
		name string
		req  tasks.CreateRequest
	}{
		{"empty title", tasks.CreateRequest{Title: "  "}},
		{"unknown policy", tasks.CreateRequest{
			Title: "t", ExecutionPolicy: "magic"}},
		{"unknown capability", tasks.CreateRequest{
			Title: "t", RequiredCapabilities: []domain.Capability{"flying"}}},
		{"zero attempts", tasks.CreateRequest{
			Title: "t", MaxAttempts: -1}},
		{"managed without capability", tasks.CreateRequest{
			Title: "t", ExecutionPolicy: domain.ExecutionPolicyManaged}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.service.Create(ctx, f.principal, tc.req)
			if domain.CodeOf(err) != domain.CodeInvalidRequest {
				t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
			}
		})
	}
}

func TestUpdateChangesRevision(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "before"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	title := "after"
	updated, err := f.service.Update(ctx, f.principal, tasks.UpdateRequest{
		TaskID:           task.ID,
		ExpectedRevision: task.Revision,
		Title:            &title,
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	if updated.Title != "after" {
		t.Fatalf("title = %q", updated.Title)
	}
	if updated.Revision != task.Revision+1 {
		t.Fatalf("revision = %d, want %d", updated.Revision, task.Revision+1)
	}
}

func TestUpdateWithStaleRevisionConflicts(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "before"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	title := "after"
	if _, err := f.service.Update(ctx, f.principal, tasks.UpdateRequest{
		TaskID:           task.ID,
		ExpectedRevision: task.Revision,
		Title:            &title,
	}); err != nil {
		t.Fatalf("Update: %v", err)
	}

	_, err = f.service.Update(ctx, f.principal, tasks.UpdateRequest{
		TaskID:           task.ID,
		ExpectedRevision: task.Revision,
		Title:            &title,
	})
	if domain.CodeOf(err) != domain.CodeRevisionConflict {
		t.Fatalf("code = %q, want revision_conflict", domain.CodeOf(err))
	}
}

func TestUpdateRequiresExpectedRevision(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "before"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	title := "after"
	_, err = f.service.Update(ctx, f.principal, tasks.UpdateRequest{
		TaskID: task.ID,
		Title:  &title,
	})
	if domain.CodeOf(err) != domain.CodeInvalidRequest {
		t.Fatalf("code = %q, want invalid_request", domain.CodeOf(err))
	}
}

func TestDependencyCycleIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	second, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{first.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	_, err = f.service.AddDependency(ctx, f.principal, first.ID, second.ID)
	if domain.CodeOf(err) != domain.CodeDependencyCycle {
		t.Fatalf("code = %q, want dependency_cycle", domain.CodeOf(err))
	}
}

func TestSelfDependencyIsRejected(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	_, err = f.service.AddDependency(ctx, f.principal, task.ID, task.ID)
	if domain.CodeOf(err) != domain.CodeDependencyCycle {
		t.Fatalf("code = %q, want dependency_cycle", domain.CodeOf(err))
	}
}

func TestSubtaskKeepsParentSemantics(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	parent, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "parent"})
	if err != nil {
		t.Fatalf("Create parent: %v", err)
	}

	child, err := f.service.CreateSubtask(ctx, f.principal, parent.ID,
		tasks.CreateRequest{Title: "child"})
	if err != nil {
		t.Fatalf("CreateSubtask: %v", err)
	}
	if child.ParentTaskID == nil || *child.ParentTaskID != parent.ID {
		t.Fatalf("parent = %v", child.ParentTaskID)
	}
	// The parent does not become blocked by its subtask.
	refreshed, err := f.service.Get(ctx, f.principal, parent.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if refreshed.Status != domain.TaskStatusReady {
		t.Fatalf("parent status = %q, want ready", refreshed.Status)
	}
}

func TestListFiltersByStatus(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	if _, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "a"}); err != nil {
		t.Fatalf("Create: %v", err)
	}
	dependency, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "dependency"})
	if err != nil {
		t.Fatalf("Create dependency: %v", err)
	}
	blocked, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "b", DependsOn: []domain.TaskID{dependency.ID},
	})
	if err != nil {
		t.Fatalf("Create blocked: %v", err)
	}
	_ = blocked

	ready, _, err := f.service.List(ctx, f.principal, tasks.ListFilter{
		Statuses: []domain.TaskStatus{domain.TaskStatusReady},
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(ready) != 2 {
		t.Fatalf("ready tasks = %d, want 2", len(ready))
	}

	pending, _, err := f.service.List(ctx, f.principal, tasks.ListFilter{
		Statuses: []domain.TaskStatus{domain.TaskStatusPending},
	})
	if err != nil {
		t.Fatalf("List: %v", err)
	}
	if len(pending) != 1 {
		t.Fatalf("pending tasks = %d, want 1", len(pending))
	}
}

func TestListRequiresReadScope(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	limited := &auth.Principal{
		AgentID:   domain.NewAgentID(),
		ProjectID: f.principal.ProjectID,
		Scopes:    []domain.Scope{domain.ScopeTasksCreate},
	}
	_, _, err := f.service.List(ctx, limited, tasks.ListFilter{})
	if domain.CodeOf(err) != domain.CodeForbidden {
		t.Fatalf("code = %q, want forbidden", domain.CodeOf(err))
	}
}

func TestGetRejectsOtherProject(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "a"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	other := &auth.Principal{
		AgentID:   domain.NewAgentID(),
		ProjectID: domain.NewProjectID(),
		Scopes:    []domain.Scope{domain.ScopeTasksRead},
	}
	_, err = f.service.Get(ctx, other, task.ID)
	if domain.CodeOf(err) != domain.CodeProjectForbidden {
		t.Fatalf("code = %q, want project_forbidden", domain.CodeOf(err))
	}
}

func TestDiagnosticsExplainBlockedTask(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	dependency, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title: "second", DependsOn: []domain.TaskID{dependency.ID},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	diagnostics, err := f.service.Diagnostics(ctx, f.principal, task.ID)
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if diagnostics.Ready {
		t.Fatal("the task must not be ready")
	}
	if len(diagnostics.BlockedBy) != 1 || diagnostics.BlockedBy[0] != dependency.ID {
		t.Fatalf("blocked by = %v", diagnostics.BlockedBy)
	}
}

func TestDiagnosticsReportManagedOnly(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{
		Title:                "managed",
		ExecutionPolicy:      domain.ExecutionPolicyManaged,
		RequiredCapabilities: []domain.Capability{domain.CapabilityManagedExecution},
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	diagnostics, err := f.service.Diagnostics(ctx, f.principal, task.ID)
	if err != nil {
		t.Fatalf("Diagnostics: %v", err)
	}
	if !diagnostics.ManagedOnly {
		t.Fatal("the managed-only reason must be reported")
	}
	if diagnostics.Ready {
		t.Fatal("a managed task must not be ready for a universal client")
	}
}

func TestUpdateRejectedWhileRunningOrInReview(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	for _, status := range []domain.TaskStatus{domain.TaskStatusRunning, domain.TaskStatusReview} {
		t.Run(string(status), func(t *testing.T) {
			task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "busy"})
			if err != nil {
				t.Fatalf("Create: %v", err)
			}
			f.setStatus(t, task.ID, status)

			title := "changed"
			_, err = f.service.Update(ctx, f.principal, tasks.UpdateRequest{
				TaskID:           task.ID,
				ExpectedRevision: task.Revision,
				Title:            &title,
			})
			if domain.CodeOf(err) != domain.CodeInvalidState {
				t.Fatalf("code = %q, want invalid_state", domain.CodeOf(err))
			}
		})
	}
}

func TestUpdateIsIdempotentByRequestKey(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	task, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "before"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	title := "after"
	req := tasks.UpdateRequest{
		TaskID:           task.ID,
		ExpectedRevision: task.Revision,
		Title:            &title,
		RequestKey:       "update-1",
	}
	first, err := f.service.Update(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	second, err := f.service.Update(ctx, f.principal, req)
	if err != nil {
		t.Fatalf("Update replay: %v", err)
	}
	if first.Revision != second.Revision {
		t.Fatalf("replay changed the revision: %d != %d", first.Revision, second.Revision)
	}
}

func TestConcurrentDependencyUpdatesCannotCreateCycle(t *testing.T) {
	f := newFixture(t)
	ctx := context.Background()

	first, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "first"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}
	second, err := f.service.Create(ctx, f.principal, tasks.CreateRequest{Title: "second"})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	type outcome struct {
		err error
	}
	results := make(chan outcome, 2)
	start := make(chan struct{})

	go func() {
		<-start
		_, err := f.service.AddDependency(ctx, f.principal, first.ID, second.ID)
		results <- outcome{err: err}
	}()
	go func() {
		<-start
		_, err := f.service.AddDependency(ctx, f.principal, second.ID, first.ID)
		results <- outcome{err: err}
	}()
	close(start)

	accepted, rejected := 0, 0
	for i := 0; i < 2; i++ {
		result := <-results
		switch {
		case result.err == nil:
			accepted++
		case domain.CodeOf(result.err) == domain.CodeDependencyCycle:
			rejected++
		default:
			t.Fatalf("unexpected error: %v", result.err)
		}
	}
	if accepted != 1 || rejected != 1 {
		t.Fatalf("accepted = %d, rejected = %d; want 1 and 1", accepted, rejected)
	}
}
