//go:build integration

package acceptance

import (
	"context"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/service/claim"
	"github.com/taskmesh/taskmesh/internal/service/commands"
	"github.com/taskmesh/taskmesh/internal/service/runs"
	"github.com/taskmesh/taskmesh/internal/service/tasks"
)

// target is the resource of an idempotent command.
type target struct {
	// task is the task of the command.
	task domain.Task
	// run is the run of the command, if the command needs one.
	run domain.Run
}

// command is one idempotent operation of the request key matrix.
//
// The target is prepared once: the replay of a command must use the very
// same target, otherwise the fingerprint of the request changes and the
// replay is a conflict by design.
type command struct {
	// name is the name of the operation.
	name string
	// prepare creates the target of the command.
	prepare func(t *testing.T, s *scenario, title string) target
	// run executes the command with a request key and a payload marker.
	run func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error
	// markerAffectsPayload reports whether the marker changes the payload
	// of the command. The claim of a task has no other payload than its
	// target, so the marker does not change it.
	markerAffectsPayload bool
}

// TestRequestKeyMatrix проверяет поведение request key для всех операций.
//
// Для каждой операции проверяется: повтор с тем же ключом и тем же payload
// возвращает сохранённый ответ, другой payload даёт conflict, а другой
// target даёт conflict (SPEC ACC-023).
func TestRequestKeyMatrix(t *testing.T) {
	commands := []command{
		{
			name:                 "task.create",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				return target{}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.tasks.Create(context.Background(), s.principal, tasks.CreateRequest{
					Title: "matrix " + marker, RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.update",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				return target{task: s.createTask(t, tasks.CreateRequest{Title: title})}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				title := "changed " + marker
				_, err := s.tasks.Update(context.Background(), s.principal, tasks.UpdateRequest{
					TaskID: item.task.ID, ExpectedRevision: item.task.Revision,
					Title: &title, RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.claim",
			markerAffectsPayload: false,
			prepare: func(t *testing.T, s *scenario, title string) target {
				return target{task: s.createTask(t, tasks.CreateRequest{Title: title})}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &item.task.ID, RequestKey: key})
				return err
			},
		},
		{
			name:                 "task.complete",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.runs.Complete(context.Background(), s.principal, runs.CompleteRequest{
					RunID: item.run.ID, FencingToken: item.run.FencingToken,
					Result:     domain.RunResult{Outcome: "success", Summary: marker},
					RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.fail",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.runs.Fail(context.Background(), s.principal, runs.FailRequest{
					RunID: item.run.ID, FencingToken: item.run.FencingToken,
					Error:      domain.RunError{Code: "temporary", Message: marker},
					RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.block",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.runs.Block(context.Background(), s.principal, runs.BlockRequest{
					RunID: item.run.ID, FencingToken: item.run.FencingToken,
					Reason:     marker,
					RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.release",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.runs.Release(context.Background(), s.principal, runs.ReleaseRequest{
					RunID: item.run.ID, FencingToken: item.run.FencingToken,
					Reason:     marker,
					RequestKey: key,
				})
				return err
			},
		},
		{
			name:                 "task.cancel",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				return target{task: s.createTask(t, tasks.CreateRequest{Title: title})}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.commands.Cancel(context.Background(), s.principal,
					commands.CancelRequest{
						TaskID: item.task.ID, Reason: marker, RequestKey: key,
					})
				return err
			},
		},
		{
			name:                 "task.resolve",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				if _, err := s.runs.Block(context.Background(), s.principal, runs.BlockRequest{
					RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
					Reason: "need a decision",
				}); err != nil {
					t.Fatalf("Block: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.commands.Resolve(context.Background(), s.principal,
					commands.ResolveRequest{
						TaskID: item.task.ID, Decision: marker, RequestKey: key,
					})
				return err
			},
		},
		{
			name:                 "task.requeue",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{Title: title})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				if _, err := s.runs.Fail(context.Background(), s.principal, runs.FailRequest{
					RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
					Error: domain.RunError{Code: "permanent", Message: "broken"},
				}); err != nil {
					t.Fatalf("Fail: %v", err)
				}
				return target{task: task, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.commands.Requeue(context.Background(), s.principal,
					commands.RequeueRequest{
						TaskID: item.task.ID, Reason: marker, RequestKey: key,
					})
				return err
			},
		},
		{
			name:                 "task.review",
			markerAffectsPayload: true,
			prepare: func(t *testing.T, s *scenario, title string) target {
				task := s.createTask(t, tasks.CreateRequest{
					Title: title, ReviewPolicy: domain.ReviewPolicyRequired,
				})
				claimed, err := s.claims.Claim(context.Background(), s.principal,
					claim.Request{TaskID: &task.ID})
				if err != nil {
					t.Fatalf("Claim: %v", err)
				}
				if _, err := s.runs.Complete(context.Background(), s.principal, runs.CompleteRequest{
					RunID: claimed.Run.ID, FencingToken: claimed.Run.FencingToken,
					Result: domain.RunResult{Outcome: "success"},
				}); err != nil {
					t.Fatalf("Complete: %v", err)
				}
				current, err := s.tasks.Get(context.Background(), s.principal, task.ID)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				return target{task: current, run: *claimed.Run}
			},
			run: func(t *testing.T, s *scenario, key domain.RequestKey, item target, marker string) error {
				_, err := s.commands.Review(context.Background(), s.principal, commands.ReviewRequest{
					TaskID: item.task.ID, RunID: item.run.ID, TaskRevision: item.task.Revision,
					Decision: domain.ReviewDecisionApproved, Summary: marker,
					RequestKey: key,
				})
				return err
			},
		},
	}

	for _, item := range commands {
		t.Run(item.name, func(t *testing.T) {
			s := newScenario(t)
			key := domain.RequestKey("matrix-key")

			primary := item.prepare(t, s, "matrix task")
			if err := item.run(t, s, key, primary, "first"); err != nil {
				t.Fatalf("the command must succeed: %v", err)
			}
			// The replay with the same payload returns the stored response.
			if err := item.run(t, s, key, primary, "first"); err != nil {
				t.Fatalf("the replay must succeed: %v", err)
			}
			// Another payload with the same key is a conflict.
			if item.markerAffectsPayload {
				err := item.run(t, s, key, primary, "second")
				if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
					t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
				}
			}
			// Another target with the same key is a conflict as well.
			alternate := item.prepare(t, s, "alternate task")
			err := item.run(t, s, key, alternate, "alternate")
			if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
				t.Fatalf("code = %q, want idempotency_conflict", domain.CodeOf(err))
			}
		})
	}
}
