//go:build integration

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/domain"
)

// bootstrapOperator creates the project alpha with an agent that may create
// tasks on behalf of the operator.
func bootstrapOperator(t *testing.T, dsn string) {
	t.Helper()
	var out bytes.Buffer
	err := run([]string{"bootstrap", "--dsn", dsn,
		"--project", "alpha", "--agent", "worker",
		"--scope", "administration,tasks:read,tasks:execute,tasks:create"}, &out)
	if err != nil {
		t.Fatalf("bootstrap: %v", err)
	}
}

// storedReviewPolicy reads the persisted review policy of the task with the
// given title.
func storedReviewPolicy(t *testing.T, dsn, title string) string {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pool.Close()

	var policy string
	err = pool.QueryRow(ctx,
		`SELECT review_policy FROM tasks WHERE title = $1`, title).Scan(&policy)
	if err != nil {
		t.Fatalf("read review policy: %v", err)
	}
	return policy
}

func TestCreateTaskSetsReviewPolicy(t *testing.T) {
	cases := []struct {
		name string
		args []string
		want domain.ReviewPolicy
	}{
		{
			name: "explicit required",
			args: []string{"--review-policy", "required"},
			want: domain.ReviewPolicyRequired,
		},
		{
			name: "explicit none",
			args: []string{"--review-policy", "none"},
			want: domain.ReviewPolicyNone,
		},
		{
			name: "default is none",
			want: domain.ReviewPolicyNone,
		},
		{
			name: "empty value is none",
			args: []string{"--review-policy", ""},
			want: domain.ReviewPolicyNone,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t)
			dsn := dsnFor(t, h)
			bootstrapOperator(t, dsn)

			title := "the task of " + tc.name
			args := append([]string{"create-task", "--dsn", dsn,
				"--project", "alpha", "--title", title,
				"--instructions", "the brief", "--json"}, tc.args...)
			var out bytes.Buffer
			if err := run(args, &out); err != nil {
				t.Fatalf("create-task: %v", err)
			}

			var task domain.Task
			if err := json.Unmarshal(out.Bytes(), &task); err != nil {
				t.Fatalf("decode the task: %v\n%s", err, out.String())
			}
			if task.ReviewPolicy != tc.want {
				t.Fatalf("review_policy of the created task = %q, want %q",
					task.ReviewPolicy, tc.want)
			}
			if got := storedReviewPolicy(t, dsn, title); got != string(tc.want) {
				t.Fatalf("stored review_policy = %q, want %q", got, tc.want)
			}
		})
	}
}

// countTasks returns the number of tasks in the isolated schema.
func countTasks(t *testing.T, dsn string) int {
	t.Helper()
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer pool.Close()

	var count int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM tasks`).Scan(&count); err != nil {
		t.Fatalf("count tasks: %v", err)
	}
	return count
}

func TestCreateTaskRejectsUnknownReviewPolicy(t *testing.T) {
	h := newHarness(t)
	dsn := dsnFor(t, h)
	bootstrapOperator(t, dsn)

	var out bytes.Buffer
	err := run([]string{"create-task", "--dsn", dsn,
		"--project", "alpha", "--title", "the rejected task",
		"--instructions", "the brief", "--review-policy", "maybe"}, &out)
	if err == nil {
		t.Fatal("an unknown review policy must be rejected")
	}
	// The CLI must reject the value itself, before the service sees the
	// request. The service error alone does not prove that.
	if !strings.Contains(err.Error(), "the allowed values are none and required") {
		t.Fatalf("the error must come from the CLI check: %v", err)
	}

	if got := countTasks(t, dsn); got != 0 {
		t.Fatalf("no task must be created, got %d", got)
	}
}
