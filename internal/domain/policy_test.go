package domain_test

import (
	"testing"
	"time"

	"github.com/taskmesh/taskmesh/internal/domain"
)

func TestEvaluateAssignmentAny(t *testing.T) {
	decision := domain.EvaluateAssignment(domain.AssignmentPolicyAny, domain.AgentID("a"), nil, domain.AgentID("b"), time.Now())
	if !decision.Allowed {
		t.Fatal("any policy must allow a different agent")
	}
}

func TestEvaluateAssignmentOriginalOnly(t *testing.T) {
	original := domain.AgentID("original")
	decision := domain.EvaluateAssignment(domain.AssignmentPolicyOriginalOnly, original, nil, domain.AgentID("other"), time.Now())
	if decision.Allowed {
		t.Fatal("original_only must reject a foreign agent")
	}
	if decision.Reason != domain.CodeAssignmentRestricted {
		t.Fatalf("reason = %q", decision.Reason)
	}

	decision = domain.EvaluateAssignment(domain.AssignmentPolicyOriginalOnly, original, nil, original, time.Now())
	if !decision.Allowed {
		t.Fatal("original_only must allow the original agent")
	}
}

func TestEvaluateAssignmentPreferOriginal(t *testing.T) {
	original := domain.AgentID("original")
	deadline := time.Now().Add(time.Hour)

	decision := domain.EvaluateAssignment(domain.AssignmentPolicyPreferOriginal, original, &deadline, domain.AgentID("other"), time.Now())
	if decision.Allowed {
		t.Fatal("prefer_original must exclude other agents before the deadline")
	}
	if decision.Reason != domain.CodeAssignmentRestricted {
		t.Fatalf("reason = %q", decision.Reason)
	}

	decision = domain.EvaluateAssignment(domain.AssignmentPolicyPreferOriginal, original, &deadline, original, time.Now())
	if !decision.Allowed {
		t.Fatal("prefer_original must allow the original agent")
	}
}

func TestEvaluateAssignmentPreferOriginalAfterTimeout(t *testing.T) {
	original := domain.AgentID("original")
	deadline := time.Now().Add(-time.Minute)

	decision := domain.EvaluateAssignment(domain.AssignmentPolicyPreferOriginal, original, &deadline, domain.AgentID("other"), time.Now())
	if !decision.Allowed {
		t.Fatal("prefer_original must fall back to other agents after the deadline")
	}
}

func TestPolicyValidity(t *testing.T) {
	for _, p := range domain.AllExecutionPolicies() {
		if !p.Valid() {
			t.Errorf("%s must be valid", p)
		}
	}
	if domain.ExecutionPolicy("bogus").Valid() {
		t.Error("bogus execution policy must be invalid")
	}
	for _, p := range domain.AllReviewPolicies() {
		if !p.Valid() {
			t.Errorf("%s must be valid", p)
		}
	}
	for _, m := range domain.AllWorkspaceModes() {
		if !m.Valid() {
			t.Errorf("%s must be valid", m)
		}
	}
	for _, p := range domain.AllAssignmentPolicies() {
		if !p.Valid() {
			t.Errorf("%s must be valid", p)
		}
	}
	for _, v := range domain.AllVerificationLevels() {
		if !v.Valid() {
			t.Errorf("%s must be valid", v)
		}
	}
	for _, s := range domain.AllScopes() {
		if !s.Valid() {
			t.Errorf("%s must be valid", s)
		}
	}
	for _, c := range domain.AllCapabilities() {
		if !c.Valid() {
			t.Errorf("%s must be valid", c)
		}
	}
}

func TestWorkspaceModeRequiresWorkspace(t *testing.T) {
	if domain.WorkspaceModeNone.RequiresWorkspace() {
		t.Error("none must not require workspace")
	}
	if !domain.WorkspaceModeRead.RequiresWorkspace() {
		t.Error("read must require workspace")
	}
	if !domain.WorkspaceModeWrite.RequiresWorkspace() {
		t.Error("write must require workspace")
	}
}
