package domain_test

import (
	"errors"
	"testing"

	"github.com/taskmesh/taskmesh/internal/domain"
)

func TestErrorCodesAreStable(t *testing.T) {
	expected := []string{
		"not_found", "forbidden", "project_forbidden", "capability_mismatch",
		"managed_execution_required", "assignment_restricted", "integration_commit_required",
		"git_remote_forbidden", "git_result_required", "git_ref_conflict", "git_head_mismatch",
		"git_base_not_ancestor", "dependencies_unsatisfied", "dependency_cycle",
		"workspace_required", "workspace_busy", "resource_busy", "task_not_claimable",
		"invalid_state", "attempts_exhausted", "no_active_run", "lease_lost",
		"stale_fencing_token", "idempotency_conflict", "revision_conflict",
		"artifact_too_large", "artifact_checksum_mismatch", "artifact_not_finalized",
		"payload_too_large", "rate_limited",
	}
	have := map[string]bool{}
	for _, code := range domain.AllErrorCodes() {
		have[string(code)] = true
	}
	for _, code := range expected {
		if !have[code] {
			t.Errorf("missing stable error code %q", code)
		}
	}
}

func TestCodeOfExtractsDomainError(t *testing.T) {
	err := domain.NewError(domain.CodeWorkspaceBusy, "workspace is busy")
	if domain.CodeOf(err) != domain.CodeWorkspaceBusy {
		t.Fatalf("code = %q", domain.CodeOf(err))
	}

	wrapped := domain.WrapError(domain.CodeLeaseLost, err, "run %s", "abc")
	if domain.CodeOf(wrapped) != domain.CodeLeaseLost {
		t.Fatalf("wrapped code = %q", domain.CodeOf(wrapped))
	}
	if !errors.Is(wrapped, err) {
		t.Fatal("cause must remain reachable")
	}
}

func TestCodeOfPlainErrorIsInternal(t *testing.T) {
	if domain.CodeOf(errors.New("boom")) != domain.CodeInternal {
		t.Fatalf("code = %q", domain.CodeOf(errors.New("boom")))
	}
	if domain.CodeOf(nil) != "" {
		t.Fatal("nil error must have empty code")
	}
}

func TestErrorDetails(t *testing.T) {
	err := domain.NewError(domain.CodeInvalidState, "bad").WithDetail("field", "title")
	if err.Details["field"] != "title" {
		t.Fatalf("details = %v", err.Details)
	}
}
