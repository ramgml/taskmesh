package domain_test

import (
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
)

func TestTaskTransitions(t *testing.T) {
	cases := []struct {
		from, to domain.TaskStatus
		allowed  bool
	}{
		{domain.TaskStatusPending, domain.TaskStatusReady, true},
		{domain.TaskStatusPending, domain.TaskStatusBlocked, true},
		{domain.TaskStatusPending, domain.TaskStatusCancelled, true},
		{domain.TaskStatusPending, domain.TaskStatusRunning, false},
		{domain.TaskStatusReady, domain.TaskStatusRunning, true},
		{domain.TaskStatusRunning, domain.TaskStatusDone, true},
		{domain.TaskStatusRunning, domain.TaskStatusReview, true},
		{domain.TaskStatusRunning, domain.TaskStatusReady, true},
		{domain.TaskStatusRunning, domain.TaskStatusFailed, true},
		{domain.TaskStatusRunning, domain.TaskStatusBlocked, true},
		{domain.TaskStatusRunning, domain.TaskStatusCancelled, true},
		{domain.TaskStatusBlocked, domain.TaskStatusPending, true},
		{domain.TaskStatusBlocked, domain.TaskStatusReady, true},
		{domain.TaskStatusReview, domain.TaskStatusDone, true},
		{domain.TaskStatusReview, domain.TaskStatusReady, true},
		{domain.TaskStatusReview, domain.TaskStatusRunning, false},
		{domain.TaskStatusFailed, domain.TaskStatusReady, true},
		{domain.TaskStatusCancelled, domain.TaskStatusReady, true},
		{domain.TaskStatusDone, domain.TaskStatusReady, false},
		{domain.TaskStatusDone, domain.TaskStatusRunning, false},
	}

	for _, tc := range cases {
		err := domain.ValidateTransition(tc.from, tc.to)
		if tc.allowed && err != nil {
			t.Errorf("transition %s -> %s must be allowed, got %v", tc.from, tc.to, err)
		}
		if !tc.allowed {
			if err == nil {
				t.Errorf("transition %s -> %s must be rejected", tc.from, tc.to)
				continue
			}
			if domain.CodeOf(err) != domain.CodeInvalidState {
				t.Errorf("transition %s -> %s code = %q", tc.from, tc.to, domain.CodeOf(err))
			}
		}
	}
}

func TestTaskStatusTerminality(t *testing.T) {
	terminal := map[domain.TaskStatus]bool{
		domain.TaskStatusDone:      true,
		domain.TaskStatusFailed:    true,
		domain.TaskStatusCancelled: true,
	}
	for _, status := range domain.AllTaskStatuses() {
		if got := status.IsTerminal(); got != terminal[status] {
			t.Errorf("%s.IsTerminal() = %v", status, got)
		}
	}
}

func TestRunStatusActive(t *testing.T) {
	if !domain.RunStatusActive.IsActive() {
		t.Fatal("active run must be active")
	}
	for _, status := range domain.AllRunStatuses() {
		if status == domain.RunStatusActive {
			continue
		}
		if status.IsActive() {
			t.Errorf("%s must not be active", status)
		}
		if !status.IsTerminal() {
			t.Errorf("%s must be terminal", status)
		}
	}
}

func TestCanTerminateRun(t *testing.T) {
	for _, status := range domain.AllRunStatuses() {
		got := domain.CanTerminateRun(status)
		want := status != domain.RunStatusActive
		if got != want {
			t.Errorf("CanTerminateRun(%s) = %v, want %v", status, got, want)
		}
	}
}

func TestViableDependencyStatuses(t *testing.T) {
	viable := map[domain.TaskStatus]bool{
		domain.TaskStatusPending:   true,
		domain.TaskStatusReady:     true,
		domain.TaskStatusRunning:   true,
		domain.TaskStatusBlocked:   true,
		domain.TaskStatusReview:    true,
		domain.TaskStatusDone:      false,
		domain.TaskStatusFailed:    false,
		domain.TaskStatusCancelled: false,
	}
	for status, want := range viable {
		if got := domain.IsViableDependencyStatus(status); got != want {
			t.Errorf("IsViableDependencyStatus(%s) = %v, want %v", status, got, want)
		}
	}
}
