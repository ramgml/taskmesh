package events

import (
	"errors"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/source"
)

func mustUUID(t *testing.T, value string) uuid.UUID {
	t.Helper()
	parsed, err := uuid.Parse(value)
	if err != nil {
		t.Fatalf("parse uuid %q: %v", value, err)
	}
	return parsed
}

func ptrUUID(value uuid.UUID) *uuid.UUID { return &value }

func ptrInt64(value int64) *int64 { return &value }

func TestEventKeyVectors(t *testing.T) {
	tests := []struct {
		name     string
		fp       Fingerprint
		wantKey  string
		wantID   string
		wantFail bool
	}{
		{
			name: "state A",
			fp: Fingerprint{
				TaskID:          mustUUID(t, "11111111-1111-4111-8111-111111111111"),
				RunID:           ptrUUID(mustUUID(t, "22222222-2222-4222-8222-222222222222")),
				Status:          "review",
				HeadCommit:      "abcdef0123456789abcdef0123456789abcdef01",
				RunTaskRevision: ptrInt64(7),
			},
			wantKey: "11111111-1111-4111-8111-111111111111|22222222-2222-4222-8222-222222222222|review|abcdef0123456789abcdef0123456789abcdef01|7",
			wantID:  "560cfa76-7da4-58ce-8069-e88213c6978b",
		},
		{
			name: "state B without a run",
			fp: Fingerprint{
				TaskID: mustUUID(t, "33333333-3333-4333-8333-333333333333"),
				Status: "cancelled",
			},
			wantKey: "33333333-3333-4333-8333-333333333333||cancelled||",
			wantID:  "94af2792-e433-51af-9256-b99f4972d63f",
		},
		{
			name: "negative vector",
			fp: Fingerprint{
				TaskID:          mustUUID(t, "11111111-1111-4111-8111-111111111111"),
				RunID:           ptrUUID(mustUUID(t, "44444444-4444-4444-8444-444444444444")),
				Status:          "failed",
				RunTaskRevision: ptrInt64(8),
			},
			wantKey: "11111111-1111-4111-8111-111111111111|44444444-4444-4444-8444-444444444444|failed||8",
			wantID:  "1c83dc12-5bea-5361-bbc8-ff7b60d9ffa0",
		},
		{
			name: "shortened head commit",
			fp: Fingerprint{
				TaskID:          mustUUID(t, "11111111-1111-4111-8111-111111111111"),
				RunID:           ptrUUID(mustUUID(t, "22222222-2222-4222-8222-222222222222")),
				Status:          "review",
				HeadCommit:      "abc1234",
				RunTaskRevision: ptrInt64(7),
			},
			wantFail: true,
		},
		{
			name: "revision without a run",
			fp: Fingerprint{
				TaskID:          mustUUID(t, "11111111-1111-4111-8111-111111111111"),
				Status:          "failed",
				RunTaskRevision: ptrInt64(7),
			},
			wantFail: true,
		},
		{
			name: "run without a revision",
			fp: Fingerprint{
				TaskID: mustUUID(t, "11111111-1111-4111-8111-111111111111"),
				RunID:  ptrUUID(mustUUID(t, "22222222-2222-4222-8222-222222222222")),
				Status: "failed",
			},
			wantFail: true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			key, err := test.fp.Key()
			if test.wantFail {
				if err == nil {
					t.Fatalf("Key() = %q, want an error", key)
				}
				return
			}
			if err != nil {
				t.Fatalf("Key(): %v", err)
			}
			if key != test.wantKey {
				t.Fatalf("Key() = %q, want %q", key, test.wantKey)
			}
			id, err := test.fp.ID()
			if err != nil {
				t.Fatalf("ID(): %v", err)
			}
			if id.String() != test.wantID {
				t.Fatalf("ID() = %s, want %s", id, test.wantID)
			}
		})
	}
}

func TestEventKeyMetadataDoesNotChangeIdentity(t *testing.T) {
	base := Fingerprint{
		TaskID:          mustUUID(t, "11111111-1111-4111-8111-111111111111"),
		RunID:           ptrUUID(mustUUID(t, "22222222-2222-4222-8222-222222222222")),
		Status:          "review",
		HeadCommit:      "abcdef0123456789abcdef0123456789abcdef01",
		RunTaskRevision: ptrInt64(7),
	}
	key, err := base.Key()
	if err != nil {
		t.Fatalf("Key(): %v", err)
	}
	// The test vector of state A (notes §6.1): updated_at, source_cursor,
	// attempt and created_at never enter the fingerprint.
	const wantKey = "11111111-1111-4111-8111-111111111111|22222222-2222-4222-8222-222222222222|review|abcdef0123456789abcdef0123456789abcdef01|7"
	if key != wantKey {
		t.Fatalf("Key() = %q, want the state A vector %q", key, wantKey)
	}
}

func TestResultKey(t *testing.T) {
	key, err := ResultKey(
		mustUUID(t, "11111111-1111-4111-8111-111111111111"),
		mustUUID(t, "22222222-2222-4222-8222-222222222222"),
		7,
		"abcdef0123456789abcdef0123456789abcdef01",
	)
	if err != nil {
		t.Fatalf("ResultKey(): %v", err)
	}
	want := "11111111-1111-4111-8111-111111111111|22222222-2222-4222-8222-222222222222|7|abcdef0123456789abcdef0123456789abcdef01"
	if key != want {
		t.Fatalf("ResultKey() = %q, want %q", key, want)
	}

	emptyHead, err := ResultKey(
		mustUUID(t, "11111111-1111-4111-8111-111111111111"),
		mustUUID(t, "22222222-2222-4222-8222-222222222222"),
		7,
		"",
	)
	if err != nil {
		t.Fatalf("ResultKey() with empty head: %v", err)
	}
	if emptyHead != want[:len(want)-40] {
		t.Fatalf("ResultKey() with empty head = %q", emptyHead)
	}
}

func TestTypeForStatus(t *testing.T) {
	tests := map[string]string{
		"review":    TypeReviewReady,
		"failed":    TypeFailed,
		"blocked":   TypeBlocked,
		"cancelled": TypeCancelled,
		"done":      TypeDone,
	}
	for status, want := range tests {
		got, ok := TypeForStatus(status)
		if !ok || got != want {
			t.Errorf("TypeForStatus(%q) = %q, %v; want %q, true", status, got, ok, want)
		}
	}
	for _, status := range []string{"pending", "ready", "running", ""} {
		if got, ok := TypeForStatus(status); ok {
			t.Errorf("TypeForStatus(%q) = %q, want no event", status, got)
		}
	}
}

func TestCanonicalReviewedRun(t *testing.T) {
	base := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	later := base.Add(time.Hour)

	runs := []source.Run{
		{ID: mustUUID(t, "11111111-1111-4111-8111-111111111111"), Status: "succeeded", Attempt: 1, StartedAt: base, FinishedAt: &base},
		{ID: mustUUID(t, "22222222-2222-4222-8222-222222222222"), Status: "succeeded", Attempt: 2, StartedAt: later, FinishedAt: &later},
		{ID: mustUUID(t, "33333333-3333-4333-8333-333333333333"), Status: "failed", Attempt: 3, StartedAt: later, FinishedAt: &later},
	}
	got := CanonicalReviewedRun(runs)
	if got == nil || got.ID.String() != "22222222-2222-4222-8222-222222222222" {
		t.Fatalf("CanonicalReviewedRun() = %+v, want attempt 2 succeeded run", got)
	}
}

func TestCanonicalReviewedRunNullsLast(t *testing.T) {
	base := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)

	// Same attempt: a finished run must win over a still-running (nil
	// finished_at) row because the OBS-012c ordering is DESC NULLS LAST.
	runs := []source.Run{
		{ID: mustUUID(t, "11111111-1111-4111-8111-111111111111"), Status: "succeeded",
			Attempt: 1, StartedAt: base},
		{ID: mustUUID(t, "22222222-2222-4222-8222-222222222222"), Status: "succeeded",
			Attempt: 1, StartedAt: base, FinishedAt: &base},
	}
	got := CanonicalReviewedRun(runs)
	if got == nil || got.ID.String() != "22222222-2222-4222-8222-222222222222" {
		t.Fatalf("CanonicalReviewedRun() = %+v, want the finished run", got)
	}
}

func TestNormalizeReviewRequiresReviewedRun(t *testing.T) {
	task := source.Task{ID: mustUUID(t, "11111111-1111-4111-8111-111111111111"), Status: "review",
		Title: "Task", ProjectID: mustUUID(t, "99999999-9999-4999-8999-999999999999"),
		UpdatedAt: time.Now().UTC()}
	project := source.Project{ID: task.ProjectID, Name: "alpha"}

	event, ok, err := Normalize(Input{Task: task, Project: project, Now: time.Now()})
	if err != nil {
		t.Fatalf("Normalize(): %v", err)
	}
	if ok || event != nil {
		t.Fatalf("Normalize() review without a run = %+v, %v; want no event", event, ok)
	}
}

func TestNormalizeInvalidHeadCommitIsSkippable(t *testing.T) {
	task := source.Task{ID: mustUUID(t, "11111111-1111-4111-8111-111111111111"), Status: "review",
		Title: "Task", ProjectID: mustUUID(t, "99999999-9999-4999-8999-999999999999"),
		UpdatedAt: time.Now().UTC()}
	runID := mustUUID(t, "22222222-2222-4222-8222-222222222222")
	run := source.Run{ID: runID, TaskID: task.ID, Status: "succeeded", Attempt: 1, RunTaskRevision: 7}
	git := source.GitResult{RunID: runID, HeadCommit: "abc1234"}

	_, _, err := Normalize(Input{
		Task:    task,
		Project: source.Project{ID: task.ProjectID, Name: "alpha"},
		Run:     &run,
		Git:     &git,
		Now:     time.Now(),
	})
	if !errors.Is(err, ErrInvalidState) {
		t.Fatalf("Normalize() with a shortened head_commit = %v, want ErrInvalidState", err)
	}
}

func TestNormalizeEventWithoutRun(t *testing.T) {
	task := source.Task{
		ID:        mustUUID(t, "33333333-3333-4333-8333-333333333333"),
		Status:    "cancelled",
		Title:     "Task",
		ProjectID: mustUUID(t, "99999999-9999-4999-8999-999999999999"),
		UpdatedAt: time.Now().UTC(),
	}
	project := source.Project{ID: task.ProjectID, Name: "alpha"}
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	event, ok, err := Normalize(Input{
		Task:         task,
		Project:      project,
		SourceCursor: "tm_evt_1",
		Now:          now,
	})
	if err != nil {
		t.Fatalf("Normalize(): %v", err)
	}
	if !ok || event == nil {
		t.Fatal("Normalize() cancelled without a run produced no event")
	}
	if event.EventKey != "33333333-3333-4333-8333-333333333333||cancelled||" {
		t.Fatalf("event_key = %q", event.EventKey)
	}
	if event.RunID != nil || event.RunTaskRevision != nil {
		t.Fatalf("run metadata = %v/%v, want nil/nil", event.RunID, event.RunTaskRevision)
	}
	if event.BaseCommit != nil || event.HeadCommit != nil || event.ResultRef != nil {
		t.Fatalf("git metadata = %v/%v/%v, want nil", event.BaseCommit, event.HeadCommit, event.ResultRef)
	}
}

func TestSnapshotSourceCursorDeterministic(t *testing.T) {
	taskID := mustUUID(t, "11111111-1111-4111-8111-111111111111")
	updated := time.Date(2026, 12, 8, 10, 0, 0, 123456789, time.UTC)
	first := SnapshotSourceCursor(taskID, updated)
	second := SnapshotSourceCursor(taskID, updated)
	if first != second {
		t.Fatalf("snapshot cursor is not deterministic: %q != %q", first, second)
	}
	if first == SnapshotSourceCursor(taskID, updated.Add(time.Second)) {
		t.Fatal("snapshot cursor ignores updated_at")
	}
}
