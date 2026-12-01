//go:build integration

package postgres_test

import (
	"context"
	"encoding/json"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
	"github.com/taskmesh/taskmesh/internal/store/postgres"
	"github.com/taskmesh/taskmesh/internal/store/postgres/testkit"
	"github.com/taskmesh/taskmesh/migrations"
)

func newStore(t *testing.T) (*postgres.Store, *testkit.Harness, *pgxpool.Pool, domain.AgentID) {
	t.Helper()
	h := testkit.New(t, testkit.Options{
		Migrations: testkit.MigrationSource{FS: migrations.FS, Dir: migrations.Dir},
	})

	projectID := h.InsertRow("projects", []string{"name"}, []any{"p-" + t.Name()})
	agentID := h.InsertRow("agents", []string{"project_id", "name", "token_hash", "scopes", "capabilities"},
		[]any{projectID, "a", "hash-" + t.Name(), []string{"tasks:read"}, []string{}})

	return postgres.NewStore(h.Pool), h, h.Pool, domain.AgentID(agentID)
}

var (
	taskID = domain.NewTaskID()
	runID1 = domain.NewRunID()
	runID2 = domain.NewRunID()
)

func fingerprint(t *testing.T, taskID domain.TaskID, payload any) domain.RequestFingerprint {
	t.Helper()
	fp, err := domain.NewRequestFingerprint("task.create", "POST /v1/tasks",
		domain.FingerprintTarget{TaskID: taskID}, payload)
	if err != nil {
		t.Fatalf("NewRequestFingerprint: %v", err)
	}
	return fp
}

func TestReserveFirstUseReturnsNil(t *testing.T) {
	store, _, pool, agentID := newStore(t)
	ctx := context.Background()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx.Rollback(ctx)

	record, err := store.Reserve(ctx, tx, agentID, "task.create", "key-1",
		fingerprint(t, domain.NewTaskID(), map[string]any{"title": "x"}),
		domain.FingerprintTarget{TaskID: taskID})
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if record != nil {
		t.Fatalf("first reservation must return nil, got %+v", record)
	}
}

func TestReserveSameFingerprintReplaysStoredResponse(t *testing.T) {
	store, _, pool, agentID := newStore(t)
	ctx := context.Background()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}

	fp := fingerprint(t, domain.NewTaskID(), map[string]any{"title": "x"})
	target := domain.FingerprintTarget{TaskID: taskID}

	record, err := store.Reserve(ctx, tx, agentID, "task.create", "key-1", fp, target)
	if err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if record != nil {
		t.Fatal("first reservation must return nil")
	}
	if err := store.Complete(ctx, tx, agentID, "task.create", "key-1", 201,
		map[string]any{"id": "task-1"}); err != nil {
		t.Fatalf("Complete: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	record, err = store.Reserve(ctx, tx2, agentID, "task.create", "key-1", fp, target)
	if err != nil {
		t.Fatalf("Reserve replay: %v", err)
	}
	if record == nil {
		t.Fatal("replay must return the stored record")
	}
	if !record.Completed {
		t.Fatal("stored record must be completed")
	}
	var decoded map[string]string
	if err := json.Unmarshal(record.Response, &decoded); err != nil {
		t.Fatalf("decode stored response %s: %v", record.Response, err)
	}
	if decoded["id"] != "task-1" {
		t.Fatalf("response = %s", record.Response)
	}
}

func TestReserveDifferentPayloadConflicts(t *testing.T) {
	store, _, pool, agentID := newStore(t)
	ctx := context.Background()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := store.Reserve(ctx, tx, agentID, "task.create", "key-1",
		fingerprint(t, domain.NewTaskID(), map[string]any{"title": "x"}),
		domain.FingerprintTarget{TaskID: taskID}); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	_, err = store.Reserve(ctx, tx2, agentID, "task.create", "key-1",
		fingerprint(t, domain.NewTaskID(), map[string]any{"title": "other"}),
		domain.FingerprintTarget{TaskID: taskID})
	if err == nil {
		t.Fatal("different payload must conflict")
	}
	if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestReserveDifferentTargetConflicts(t *testing.T) {
	store, _, pool, agentID := newStore(t)
	ctx := context.Background()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	if _, err := store.Reserve(ctx, tx, agentID, "task.complete", "key-1",
		fingerprint(t, domain.NewTaskID(), map[string]any{"outcome": "ok"}),
		domain.FingerprintTarget{TaskID: taskID, RunID: runID1}); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	_, err = store.Reserve(ctx, tx2, agentID, "task.complete", "key-1",
		fingerprint(t, domain.NewTaskID(), map[string]any{"outcome": "ok"}),
		domain.FingerprintTarget{TaskID: taskID, RunID: runID2})
	if err == nil {
		t.Fatal("another target resource must conflict")
	}
	if domain.CodeOf(err) != domain.CodeIdempotencyConflict {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}
}

func TestConcurrentSameKeyCreatesOneReservation(t *testing.T) {
	store, _, pool, agentID := newStore(t)
	ctx := context.Background()

	fp := fingerprint(t, domain.NewTaskID(), map[string]any{"title": "x"})
	target := domain.FingerprintTarget{TaskID: taskID}

	const workers = 6

	var (
		wg       sync.WaitGroup
		mutex    sync.Mutex
		reserved int
		replayed int
		failed   []error
	)

	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()

			tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
			if err != nil {
				mutex.Lock()
				failed = append(failed, err)
				mutex.Unlock()
				return
			}

			record, err := store.Reserve(ctx, tx, agentID, "task.create", "key-1", fp, target)
			switch {
			case err != nil:
				_ = tx.Rollback(ctx)
				mutex.Lock()
				failed = append(failed, err)
				mutex.Unlock()
			case record == nil:
				// This goroutine owns the domain mutation.
				if err := store.Complete(ctx, tx, agentID, "task.create", "key-1", 201,
					map[string]any{"id": "task-1"}); err != nil {
					_ = tx.Rollback(ctx)
					mutex.Lock()
					failed = append(failed, err)
					mutex.Unlock()
					return
				}
				if err := tx.Commit(ctx); err != nil {
					mutex.Lock()
					failed = append(failed, err)
					mutex.Unlock()
					return
				}
				mutex.Lock()
				reserved++
				mutex.Unlock()
			default:
				// The request is replayed from the stored response.
				_ = tx.Rollback(ctx)
				mutex.Lock()
				replayed++
				mutex.Unlock()
			}
		}()
	}
	wg.Wait()

	for _, err := range failed {
		t.Errorf("worker failed: %v", err)
	}
	if reserved != 1 {
		t.Fatalf("expected exactly one reservation, got %d (replayed: %d)", reserved, replayed)
	}
	if replayed != workers-1 {
		t.Fatalf("expected %d replays, got %d", workers-1, replayed)
	}
}

func TestReleaseAllowsRetry(t *testing.T) {
	store, _, pool, agentID := newStore(t)
	ctx := context.Background()

	tx, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	fp := fingerprint(t, domain.NewTaskID(), map[string]any{"title": "x"})
	target := domain.FingerprintTarget{TaskID: taskID}
	if _, err := store.Reserve(ctx, tx, agentID, "task.create", "key-1", fp, target); err != nil {
		t.Fatalf("Reserve: %v", err)
	}
	if err := store.Release(ctx, tx, agentID, "task.create", "key-1"); err != nil {
		t.Fatalf("Release: %v", err)
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatalf("commit: %v", err)
	}

	tx2, err := pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		t.Fatalf("begin: %v", err)
	}
	defer tx2.Rollback(ctx)

	record, err := store.Reserve(ctx, tx2, agentID, "task.create", "key-1", fp, target)
	if err != nil {
		t.Fatalf("Reserve after release: %v", err)
	}
	if record != nil {
		t.Fatal("released key must be reservable again")
	}
}
