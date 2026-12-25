//go:build integration

package contract

import (
	"testing"

	"gopkg.in/yaml.v3"
)

// findingsSchema is the part of a JSON schema the findings contract checks.
type findingsSchema struct {
	Type       any                  `yaml:"type"`
	Ref        string               `yaml:"$ref"`
	Required   []string             `yaml:"required"`
	Properties map[string]yaml.Node `yaml:"properties"`
	Items      *findingsSchema      `yaml:"items"`
	AnyOf      []findingsSchema     `yaml:"anyOf"`
	Enum       []string             `yaml:"enum"`
}

func schemaOf(t *testing.T, name string) findingsSchema {
	t.Helper()
	parsed := loadDocument(t)
	node, ok := parsed.Components.Schemas[name]
	if !ok {
		t.Fatalf("the schema %q is not documented", name)
	}
	var schema findingsSchema
	if err := node.Decode(&schema); err != nil {
		t.Fatalf("decode schema %q: %v", name, err)
	}
	return schema
}

func propertyOf(t *testing.T, schema findingsSchema, owner, field string) findingsSchema {
	t.Helper()
	node, ok := schema.Properties[field]
	if !ok {
		t.Fatalf("the schema %q has no property %q", owner, field)
	}
	var property findingsSchema
	if err := node.Decode(&property); err != nil {
		t.Fatalf("decode property %s.%s: %v", owner, field, err)
	}
	return property
}

func requireFields(t *testing.T, schema findingsSchema, owner string, fields ...string) {
	t.Helper()
	required := make(map[string]bool, len(schema.Required))
	for _, field := range schema.Required {
		required[field] = true
	}
	for _, field := range fields {
		if !required[field] {
			t.Errorf("schema %q must require %q; required = %v", owner, field, schema.Required)
		}
	}
}

func hasType(schema findingsSchema, want string) bool {
	if value, ok := schema.Type.(string); ok && value == want {
		return true
	}
	if list, ok := schema.Type.([]any); ok {
		for _, item := range list {
			if value, ok := item.(string); ok && value == want {
				return true
			}
		}
	}
	return false
}

func isNullableSchema(schema findingsSchema) bool {
	if hasType(schema, "null") {
		return true
	}
	for _, variant := range schema.AnyOf {
		if hasType(variant, "null") {
			return true
		}
	}
	return false
}

func hasRef(schema findingsSchema, target string) bool {
	if schema.Ref == target {
		return true
	}
	for _, variant := range schema.AnyOf {
		if variant.Ref == target {
			return true
		}
	}
	return false
}

func pathResponseSchema(t *testing.T, path, method, status string) findingsSchema {
	t.Helper()
	parsed := loadDocument(t)
	operations, ok := parsed.Paths[path]
	if !ok {
		t.Fatalf("the path %q is not documented", path)
	}
	node, ok := operations[method]
	if !ok {
		t.Fatalf("the operation %s %s is not documented", method, path)
	}
	var operation struct {
		Responses map[string]yaml.Node `yaml:"responses"`
	}
	if err := node.Decode(&operation); err != nil {
		t.Fatalf("decode operation %s %s: %v", method, path, err)
	}
	responseNode, ok := operation.Responses[status]
	if !ok {
		t.Fatalf("the operation %s %s has no response %s", method, path, status)
	}
	var response struct {
		Content map[string]struct {
			Schema yaml.Node `yaml:"schema"`
		} `yaml:"content"`
	}
	if err := responseNode.Decode(&response); err != nil {
		t.Fatalf("decode response %s %s: %v", method, path, err)
	}
	content, ok := response.Content["application/json"]
	if !ok {
		t.Fatalf("the response %s %s has no application/json body", method, path)
	}
	var schema findingsSchema
	if err := content.Schema.Decode(&schema); err != nil {
		t.Fatalf("decode response schema %s %s: %v", method, path, err)
	}
	return schema
}

// TestFindingsDeliveryContractSchemas checks the OpenAPI contract of the
// findings delivery read models (FIND-003..FIND-013, ACC-030..034).
func TestFindingsDeliveryContractSchemas(t *testing.T) {
	taskDetail := schemaOf(t, "TaskDetail")
	requireFields(t, taskDetail, "TaskDetail", "task", "reviews", "last_review")
	reviews := propertyOf(t, taskDetail, "TaskDetail", "reviews")
	if !hasType(reviews, "array") ||
		reviews.Items == nil || reviews.Items.Ref != "#/components/schemas/ReviewView" {
		t.Errorf("TaskDetail.reviews must be an array of ReviewView: %+v", reviews)
	}
	lastReview := propertyOf(t, taskDetail, "TaskDetail", "last_review")
	if !hasRef(lastReview, "#/components/schemas/ReviewView") || !isNullableSchema(lastReview) {
		t.Errorf("TaskDetail.last_review must be a nullable ReviewView: %+v", lastReview)
	}

	claimResult := schemaOf(t, "ClaimResult")
	continuation := propertyOf(t, claimResult, "ClaimResult", "continuation")
	if !hasRef(continuation, "#/components/schemas/ClaimContinuation") ||
		!isNullableSchema(continuation) {
		t.Errorf("ClaimResult.continuation must be a nullable ClaimContinuation: %+v", continuation)
	}
	claimContinuation := schemaOf(t, "ClaimContinuation")
	requireFields(t, claimContinuation, "ClaimContinuation",
		"review_id", "continuation_of", "task_revision", "summary", "findings")
	for _, field := range []string{
		"review_id", "continuation_of", "task_revision", "content_revision", "head_commit", "summary", "findings",
	} {
		propertyOf(t, claimContinuation, "ClaimContinuation", field)
	}
	if head := propertyOf(t, claimContinuation, "ClaimContinuation", "head_commit"); !isNullableSchema(head) {
		t.Errorf("ClaimContinuation.head_commit must be nullable: %+v", head)
	}
	contFindings := propertyOf(t, claimContinuation, "ClaimContinuation", "findings")
	if !hasType(contFindings, "array") ||
		contFindings.Items == nil || contFindings.Items.Ref != "#/components/schemas/FindingView" {
		t.Errorf("ClaimContinuation.findings must be an array of FindingView: %+v", contFindings)
	}

	findingView := schemaOf(t, "FindingView")
	requireFields(t, findingView, "FindingView", "id", "severity", "body", "required")
	for _, field := range []string{"id", "severity", "path", "line", "body", "required"} {
		propertyOf(t, findingView, "FindingView", field)
	}
	if path := propertyOf(t, findingView, "FindingView", "path"); !isNullableSchema(path) {
		t.Errorf("FindingView.path must be nullable: %+v", path)
	}
	if line := propertyOf(t, findingView, "FindingView", "line"); !isNullableSchema(line) {
		t.Errorf("FindingView.line must be nullable: %+v", line)
	}

	reviewView := schemaOf(t, "ReviewView")
	requireFields(t, reviewView, "ReviewView",
		"id", "task_id", "run_id", "task_revision", "reviewer_id",
		"decision", "summary", "findings", "resolved_finding_ids", "created_at")
	for _, field := range []string{
		"id", "task_id", "run_id", "task_revision", "content_revision", "head_commit",
		"reviewer_id", "decision", "summary", "findings", "resolved_finding_ids", "created_at",
	} {
		propertyOf(t, reviewView, "ReviewView", field)
	}

	taskSchema := schemaOf(t, "Task")
	for _, field := range []string{"revision", "content_revision"} {
		propertyOf(t, taskSchema, "Task", field)
	}
	runSchema := schemaOf(t, "Run")
	propertyOf(t, runSchema, "Run", "task_lifecycle_revision")
	runSnapshot := propertyOf(t, runSchema, "Run", "task_snapshot")
	for _, field := range []string{"revision", "content_revision"} {
		propertyOf(t, runSnapshot, "Run.task_snapshot", field)
	}
	reviewRequest := schemaOf(t, "ReviewRequest")
	propertyOf(t, reviewRequest, "ReviewRequest", "resolved_finding_ids")
	reviewFindings := propertyOf(t, reviewView, "ReviewView", "findings")
	if !hasType(reviewFindings, "array") ||
		reviewFindings.Items == nil || reviewFindings.Items.Ref != "#/components/schemas/FindingView" {
		t.Errorf("ReviewView.findings must be an array of FindingView: %+v", reviewFindings)
	}
	decision := propertyOf(t, reviewView, "ReviewView", "decision")
	if len(decision.Enum) != 2 || decision.Enum[0] != "approved" ||
		decision.Enum[1] != "changes_requested" {
		t.Errorf("ReviewView.decision enum = %v", decision.Enum)
	}
	if head := propertyOf(t, reviewView, "ReviewView", "head_commit"); !isNullableSchema(head) {
		t.Errorf("ReviewView.head_commit must be nullable: %+v", head)
	}

	// FIND-013: finding.id is optional in the review request on both
	// transports, so the request schema must document it without requiring it.
	requestFinding := schemaOf(t, "ReviewFinding")
	propertyOf(t, requestFinding, "ReviewFinding", "id")
	for _, field := range requestFinding.Required {
		if field == "id" {
			t.Errorf("ReviewFinding.id must stay optional in the request: required = %v", requestFinding.Required)
		}
	}
	requireFields(t, requestFinding, "ReviewFinding", "severity", "body")

	handoff := schemaOf(t, "GitHandoffReadModel")
	requireFields(t, handoff, "GitHandoffReadModel",
		"git_available", "profile", "handoff", "findings", "review_id", "summary", "review")
	if gitAvailable := propertyOf(t, handoff, "GitHandoffReadModel", "git_available"); !hasType(gitAvailable, "boolean") {
		t.Errorf("GitHandoffReadModel.git_available must be boolean: %+v", gitAvailable)
	}
	profile := propertyOf(t, handoff, "GitHandoffReadModel", "profile")
	if !hasRef(profile, "#/components/schemas/GitProfile") || !isNullableSchema(profile) {
		t.Errorf("GitHandoffReadModel.profile must be nullable GitProfile: %+v", profile)
	}
	handoffField := propertyOf(t, handoff, "GitHandoffReadModel", "handoff")
	if !hasRef(handoffField, "#/components/schemas/GitHandoff") || !isNullableSchema(handoffField) {
		t.Errorf("GitHandoffReadModel.handoff must be nullable GitHandoff: %+v", handoffField)
	}
	handoffFindings := propertyOf(t, handoff, "GitHandoffReadModel", "findings")
	if !hasType(handoffFindings, "array") ||
		handoffFindings.Items == nil || handoffFindings.Items.Ref != "#/components/schemas/FindingView" {
		t.Errorf("GitHandoffReadModel.findings must be an array of FindingView: %+v", handoffFindings)
	}
	handoffReview := propertyOf(t, handoff, "GitHandoffReadModel", "review")
	if !hasRef(handoffReview, "#/components/schemas/ReviewView") || !isNullableSchema(handoffReview) {
		t.Errorf("GitHandoffReadModel.review must be nullable ReviewView: %+v", handoffReview)
	}
	if reviewID := propertyOf(t, handoff, "GitHandoffReadModel", "review_id"); !isNullableSchema(reviewID) {
		t.Errorf("GitHandoffReadModel.review_id must be nullable: %+v", reviewID)
	}
	if summary := propertyOf(t, handoff, "GitHandoffReadModel", "summary"); !isNullableSchema(summary) {
		t.Errorf("GitHandoffReadModel.summary must be nullable: %+v", summary)
	}
	propertyOf(t, handoff, "GitHandoffReadModel", "continuation_of")
	for _, field := range []string{"head_commit", "delivery", "result_ref", "base_commit", "target_branch", "inputs", "checks", "verification"} {
		property := propertyOf(t, handoff, "GitHandoffReadModel", field)
		if field != "inputs" && field != "checks" && !isNullableSchema(property) {
			t.Errorf("GitHandoffReadModel.%s must be nullable: %+v", field, property)
		}
	}

	event := schemaOf(t, "Event")
	data := propertyOf(t, event, "Event", "data")
	for _, field := range []string{"phase", "task_id", "task_revision", "summary", "findings", "head_commit"} {
		propertyOf(t, data, "Event.data", field)
	}
	phase := propertyOf(t, data, "Event.data", "phase")
	if len(phase.Enum) != 2 || phase.Enum[0] != "submitted" || phase.Enum[1] != "decision" {
		t.Errorf("Event.data.phase enum = %v", phase.Enum)
	}
	eventFindings := propertyOf(t, data, "Event.data", "findings")
	if !hasType(eventFindings, "array") ||
		eventFindings.Items == nil || eventFindings.Items.Ref != "#/components/schemas/FindingView" {
		t.Errorf("Event.data.findings must be an array of FindingView: %+v", eventFindings)
	}
	if eventRevision := propertyOf(t, data, "Event.data", "task_revision"); !isNullableSchema(eventRevision) {
		t.Errorf("Event.data.task_revision must be nullable: %+v", eventRevision)
	}
	if eventContentRevision := propertyOf(t, data, "Event.data", "content_revision"); !isNullableSchema(eventContentRevision) {
		t.Errorf("Event.data.content_revision must be nullable: %+v", eventContentRevision)
	}
	if eventHead := propertyOf(t, data, "Event.data", "head_commit"); !isNullableSchema(eventHead) {
		t.Errorf("Event.data.head_commit must be nullable: %+v", eventHead)
	}

	// The documented routes must point at the reviewed schemas.
	if schema := pathResponseSchema(t, "/v1/tasks/{id}", "get", "200"); schema.Ref != "#/components/schemas/TaskDetail" {
		t.Errorf("GET /v1/tasks/{id} 200 schema = %q, want TaskDetail", schema.Ref)
	}
	if schema := pathResponseSchema(t, "/v1/claims", "post", "200"); schema.Ref != "#/components/schemas/ClaimResult" {
		t.Errorf("POST /v1/claims 200 schema = %q, want ClaimResult", schema.Ref)
	}
	if schema := pathResponseSchema(t, "/v1/runs/{id}/git-handoff", "get", "200"); schema.Ref != "#/components/schemas/GitHandoffReadModel" {
		t.Errorf("GET /v1/runs/{id}/git-handoff 200 schema = %q, want GitHandoffReadModel", schema.Ref)
	}
	eventsPage := pathResponseSchema(t, "/v1/events", "get", "200")
	events := propertyOf(t, eventsPage, "GET /v1/events 200", "events")
	if !hasType(events, "array") || events.Items == nil || events.Items.Ref != "#/components/schemas/Event" {
		t.Errorf("GET /v1/events events must be an array of Event: %+v", events)
	}
	propertyOf(t, eventsPage, "GET /v1/events 200", "next_cursor")
}
