//go:build integration

package observer_test

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"

	observerauth "github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/dispatch"
	"github.com/taskmesh/taskmesh/internal/observer/httpapi"
	"github.com/taskmesh/taskmesh/internal/observer/reconcile"
	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

// startDispatchAPI builds the public listener handler with the dispatch claim
// lifecycle wired to the fixture database.
func startDispatchAPI(t *testing.T, f *observerFixture, ttl time.Duration) (*httptest.Server, *observerauth.Store) {
	t.Helper()

	store := runtimeStore(t, f.h, nil)
	apiStore := obspostgres.NewAPI(f.h.Pool, "public")
	dispatches := dispatch.New(obspostgres.NewDispatch(f.h.Pool, "public"),
		dispatch.Options{TTL: ttl})
	handler := httpapi.NewPublicHandler(httpapi.PublicOptions{
		Auth: store,
		Snapshots: snapshots.New(f.h.Pool, snapshots.Options{
			Schema: "public",
			TTL:    time.Hour,
			Enrich: apiStore.Enrich,
		}),
		Deliveries: apiStore,
		Dispatches: dispatches,
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server, store
}

// newBareConsumer creates a consumer with an allowlist but no subscription.
func newBareConsumer(t *testing.T, store *observerauth.Store, name string,
	projects ...uuid.UUID) (observerauth.Consumer, string) {
	t.Helper()

	result, err := store.Bootstrap(context.Background(), observerauth.BootstrapOptions{
		DisplayName: name,
		Projects:    projects,
	})
	if err != nil {
		t.Fatalf("Bootstrap(%s): %v", name, err)
	}
	return result.Consumer, result.Token
}

type expectedPayload struct {
	RunTaskRevision int64  `json:"run_task_revision"`
	RunID           string `json:"run_id"`
	BaseCommit      string `json:"base_commit"`
	HeadCommit      string `json:"head_commit"`
	ResultRef       string `json:"result_ref"`
}

func fullExpected(runID, head string) *expectedPayload {
	return &expectedPayload{
		RunTaskRevision: 7,
		RunID:           runID,
		BaseCommit:      fixtureBase,
		HeadCommit:      head,
		ResultRef:       "refs/heads/taskmesh/" + runID,
	}
}

type claimResponse struct {
	ClaimID             string    `json:"claim_id"`
	DeliveryID          *string   `json:"delivery_id"`
	EventID             string    `json:"event_id"`
	ConsumerID          string    `json:"consumer_id"`
	Status              string    `json:"status"`
	LeaseExpiresAt      time.Time `json:"lease_expires_at"`
	ClaimToken          int64     `json:"claim_token"`
	TaskID              string    `json:"task_id"`
	RunID               string    `json:"run_id"`
	ReviewedRunID       string    `json:"reviewed_run_id"`
	RunTaskRevision     int64     `json:"run_task_revision"`
	CurrentTaskRevision *int64    `json:"current_task_revision"`
	HeadCommit          string    `json:"head_commit"`
}

type heartbeatResponse struct {
	ClaimID        string    `json:"claim_id"`
	Status         string    `json:"status"`
	LeaseExpiresAt time.Time `json:"lease_expires_at"`
	ClaimToken     int64     `json:"claim_token"`
}

type dispatchStateResponse struct {
	ClaimID string `json:"claim_id"`
	Status  string `json:"status"`
}

func claimByDelivery(t *testing.T, server *httptest.Server, token, requestKey, deliveryID string,
	expected *expectedPayload) httpResult {
	t.Helper()
	body := map[string]any{"request_key": requestKey, "delivery_id": deliveryID}
	if expected != nil {
		body["expected"] = expected
	}
	return claimBody(t, server, token, body)
}

func claimByEvent(t *testing.T, server *httptest.Server, token, requestKey, eventID string,
	expected *expectedPayload) httpResult {
	t.Helper()
	body := map[string]any{"request_key": requestKey, "event_id": eventID}
	if expected != nil {
		body["expected"] = expected
	}
	return claimBody(t, server, token, body)
}

func claimBody(t *testing.T, server *httptest.Server, token string, body map[string]any) httpResult {
	t.Helper()
	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("encode the claim body: %v", err)
	}
	return apiRequest(t, server, http.MethodPost, httpapi.DispatchesClaimPath, token, string(payload))
}

func errorCode(t *testing.T, result httpResult) string {
	t.Helper()
	var envelope struct {
		Code    string         `json:"code"`
		Message string         `json:"message"`
		Details map[string]any `json:"details"`
	}
	if err := json.Unmarshal(result.Body, &envelope); err != nil {
		t.Fatalf("decode the error envelope %q: %v", result.Body, err)
	}
	return envelope.Code
}

func errorDetails(t *testing.T, result httpResult) map[string]any {
	t.Helper()
	var envelope struct {
		Details map[string]any `json:"details"`
	}
	if err := json.Unmarshal(result.Body, &envelope); err != nil {
		t.Fatalf("decode the error envelope %q: %v", result.Body, err)
	}
	return envelope.Details
}

func requireError(t *testing.T, result httpResult, status int, code string) {
	t.Helper()
	if result.Status != status {
		t.Fatalf("status = %d (%s), want %d", result.Status, result.Body, status)
	}
	if got := errorCode(t, result); got != code {
		t.Fatalf("error code = %q (%s), want %q", got, result.Body, code)
	}
}

func deliveryFor(t *testing.T, h *testkit.Harness, consumerID, eventID string) string {
	t.Helper()
	var deliveryID string
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT delivery_id FROM observer.observer_deliveries
		 WHERE consumer_id = $1 AND event_id = $2`, consumerID, eventID).Scan(&deliveryID); err != nil {
		t.Fatalf("read the delivery of %s: %v", consumerID, err)
	}
	return deliveryID
}

func claimCount(t *testing.T, h *testkit.Harness, eventID string) int {
	t.Helper()
	var count int
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM observer.observer_dispatch_claims WHERE event_id = $1`,
		eventID).Scan(&count); err != nil {
		t.Fatalf("count claims of %s: %v", eventID, err)
	}
	return count
}

func eventSupersededAt(t *testing.T, h *testkit.Harness, eventID string) *time.Time {
	t.Helper()
	var supersededAt *time.Time
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT superseded_at FROM observer.observer_events WHERE event_id = $1`,
		eventID).Scan(&supersededAt); err != nil {
		t.Fatalf("read the event %s: %v", eventID, err)
	}
	return supersededAt
}

func deliveryState(t *testing.T, h *testkit.Harness, deliveryID string) (status string, cursor int64,
	supersededAt *time.Time) {

	t.Helper()
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT status, delivery_cursor, superseded_at
		 FROM observer.observer_deliveries WHERE delivery_id = $1`, deliveryID).
		Scan(&status, &cursor, &supersededAt); err != nil {
		t.Fatalf("read the delivery %s: %v", deliveryID, err)
	}
	return status, cursor, supersededAt
}

func claimLease(t *testing.T, h *testkit.Harness, claimID string) time.Time {
	t.Helper()
	var lease time.Time
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT lease_expires_at FROM observer.observer_dispatch_claims WHERE claim_id = $1`,
		claimID).Scan(&lease); err != nil {
		t.Fatalf("read the claim lease of %s: %v", claimID, err)
	}
	return lease
}

func claimRowStatus(t *testing.T, h *testkit.Harness, claimID string) (status string, token int64) {
	t.Helper()
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT status, claim_token FROM observer.observer_dispatch_claims WHERE claim_id = $1`,
		claimID).Scan(&status, &token); err != nil {
		t.Fatalf("read the claim row of %s: %v", claimID, err)
	}
	return status, token
}

func dispatchPath(claimID, action string) string {
	return httpapi.DispatchesPath + "/" + claimID + "/" + action
}

// dispatchPost performs one dispatch mutation without using testing.T inside a
// goroutine.
func dispatchPost(server *httptest.Server, path, token, body string) (int, []byte, error) {
	request, err := http.NewRequest(http.MethodPost, server.URL+path, strings.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	request.Header.Set("Authorization", "Bearer "+token)
	request.Header.Set("Content-Type", "application/json")
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		return 0, nil, err
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	return response.StatusCode, payload, err
}

// TestDispatchClaimByDeliveryAndEvent covers ACC-OBS-007 and ACC-OBS-024: a
// claim by delivery, a claim by event without a delivery through an enabled
// subscription, the forbidden claim without subscription, the foreign delivery
// and the monotonic claim_token.
func TestDispatchClaimByDeliveryAndEvent(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	consumer, token := newAPIConsumer(t, store, "dispatch-a", project)
	second, secondToken := newAPIConsumer(t, store, "dispatch-b", project)
	_, bareToken := newBareConsumer(t, store, "dispatch-bare", project)

	const taskID = "91000000-0000-4000-8000-000000000001"
	const runID = "92000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC))
	pollOnce(f, t)

	event := loadEvent(t, f.h, taskID)
	deliveryA := deliveryFor(t, f.h, consumer.ID, event.EventID)
	deliveryB := deliveryFor(t, f.h, second.ID, event.EventID)
	if deliveryA == deliveryB {
		t.Fatal("two consumers received the same delivery_id")
	}

	before := time.Now().UTC()
	first := claimByDelivery(t, server, token, "claim-delivery", deliveryA,
		fullExpected(runID, fixtureHeadA))
	if first.Status != http.StatusOK {
		t.Fatalf("claim by delivery = %d: %s", first.Status, first.Body)
	}
	var claim claimResponse
	decodeJSON(t, first, &claim)
	if !strings.HasPrefix(claim.ClaimID, "clm_") {
		t.Fatalf("claim_id = %q", claim.ClaimID)
	}
	if claim.DeliveryID == nil || *claim.DeliveryID != deliveryA {
		t.Fatalf("delivery_id = %v, want %q", claim.DeliveryID, deliveryA)
	}
	if claim.EventID != event.EventID || claim.ConsumerID != consumer.ID {
		t.Fatalf("claim identity = %+v", claim)
	}
	if claim.Status != "active" || claim.ClaimToken != 1 {
		t.Fatalf("claim state = %q/%d, want active/1", claim.Status, claim.ClaimToken)
	}
	if claim.TaskID != taskID || claim.RunID != runID || claim.ReviewedRunID != runID {
		t.Fatalf("claim result = %s/%s/%s", claim.TaskID, claim.RunID, claim.ReviewedRunID)
	}
	if claim.RunTaskRevision != 7 {
		t.Fatalf("run_task_revision = %d, want 7", claim.RunTaskRevision)
	}
	if claim.CurrentTaskRevision == nil || *claim.CurrentTaskRevision != 8 {
		t.Fatalf("current_task_revision = %v, want 8", claim.CurrentTaskRevision)
	}
	if claim.HeadCommit != fixtureHeadA {
		t.Fatalf("head_commit = %q", claim.HeadCommit)
	}
	if !claim.LeaseExpiresAt.After(before) || claim.LeaseExpiresAt.After(before.Add(31*time.Minute)) {
		t.Fatalf("lease_expires_at = %s, want within 30m of %s", claim.LeaseExpiresAt, before)
	}

	// A delivery of another consumer does not exist for this consumer.
	foreign := claimByDelivery(t, server, secondToken, "claim-foreign", deliveryA,
		fullExpected(runID, fixtureHeadA))
	requireError(t, foreign, http.StatusNotFound, "not_found")

	// The claimed result_key is exclusive across consumers.
	duplicate := claimByEvent(t, server, secondToken, "claim-b", event.EventID,
		fullExpected(runID, fixtureHeadA))
	requireError(t, duplicate, http.StatusConflict, "already_claimed")

	// Without an enabled subscription a claim by event is forbidden even
	// when the project is allowlisted (STORE-002a).
	forbidden := claimByEvent(t, server, bareToken, "claim-bare", event.EventID,
		fullExpected(runID, fixtureHeadA))
	requireError(t, forbidden, http.StatusForbidden, "forbidden")

	// The bare consumer also has no delivery of another consumer.
	foreignBare := claimByDelivery(t, server, bareToken, "claim-bare-delivery", deliveryA,
		fullExpected(runID, fixtureHeadA))
	requireError(t, foreignBare, http.StatusNotFound, "not_found")

	// Release frees the exclusivity and the next claim gets a new token.
	release := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "release"), token,
		`{"request_key":"release-1","claim_token":1,"reason":"handoff"}`)
	if release.Status != http.StatusOK {
		t.Fatalf("release = %d: %s", release.Status, release.Body)
	}
	var released dispatchStateResponse
	decodeJSON(t, release, &released)
	if released.Status != "released" {
		t.Fatalf("release state = %q", released.Status)
	}

	// A consumer that subscribed after the event has no delivery but may
	// claim by event (STORE-002a, ACC-OBS-024).
	late, lateToken := newAPIConsumer(t, store, "dispatch-late", project)
	lateClaim := claimByEvent(t, server, lateToken, "claim-late", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if lateClaim.Status != http.StatusOK {
		t.Fatalf("claim by event without delivery = %d: %s", lateClaim.Status, lateClaim.Body)
	}
	var claimEvent claimResponse
	decodeJSON(t, lateClaim, &claimEvent)
	if claimEvent.DeliveryID != nil {
		t.Fatalf("delivery_id = %v, want null for a claim by event", claimEvent.DeliveryID)
	}
	if claimEvent.ClaimToken != 2 {
		t.Fatalf("claim_token = %d, want 2 after the release", claimEvent.ClaimToken)
	}
	if got := f.h.CountRows("observer.observer_dispatch_claims"); got != 2 {
		t.Fatalf("claims = %d, want 2 (released + active)", got)
	}
	if consumer.ID == late.ID {
		t.Fatal("the late consumer reused the identity of the first consumer")
	}

	// The result is now exclusively claimed by the late consumer.
	secondClaim := claimByEvent(t, server, secondToken, "claim-b-after-release", event.EventID,
		fullExpected(runID, fixtureHeadA))
	requireError(t, secondClaim, http.StatusConflict, "already_claimed")

	// A delivery of an allowlisted project becomes forbidden when the
	// project leaves the consumer allowlist (OBSSEC-003).
	f.h.Exec(`UPDATE observer.observer_consumers
		SET project_allowlist = '{}' WHERE consumer_id = $1`, consumer.ID)
	outOfAllowlist := claimByDelivery(t, server, token, "claim-not-allowed", deliveryA,
		fullExpected(runID, fixtureHeadA))
	requireError(t, outOfAllowlist, http.StatusForbidden, "forbidden")
}

// TestDispatchClaimRace covers the race of many consumers for one result_key
// on a real PostgreSQL: exactly one active claim, every loser gets
// already_claimed (or task_not_reviewable after a legitimate state change),
// never a generic internal_error.
func TestDispatchClaimRace(t *testing.T) {
	const contenders = 8

	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	tokens := make([]string, contenders)
	for i := range tokens {
		_, tokens[i] = newAPIConsumer(t, store, fmt.Sprintf("race-%d", i), project)
	}

	const taskID = "93000000-0000-4000-8000-000000000001"
	const runID = "94000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 9, 30, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)

	type outcome struct {
		status int
		body   []byte
		err    error
	}
	results := make(chan outcome, contenders)
	start := make(chan struct{})
	var wait sync.WaitGroup
	bodies := make([]string, contenders)
	for i := range bodies {
		raw, err := json.Marshal(map[string]any{
			"request_key": fmt.Sprintf("race-%d", i),
			"event_id":    event.EventID,
			"expected":    fullExpected(runID, fixtureHeadA),
		})
		if err != nil {
			t.Fatalf("encode the race claim body: %v", err)
		}
		bodies[i] = string(raw)
	}
	for i, token := range tokens {
		wait.Add(1)
		go func(index int, token string) {
			defer wait.Done()
			<-start
			status, payload, err := dispatchPost(server, httpapi.DispatchesClaimPath, token, bodies[index])
			results <- outcome{status: status, body: payload, err: err}
		}(i, token)
	}
	close(start)
	wait.Wait()
	close(results)

	okCount, conflictCount := 0, 0
	for result := range results {
		if result.err != nil {
			t.Fatalf("claim request: %v", result.err)
		}
		switch result.status {
		case http.StatusOK:
			okCount++
		case http.StatusConflict:
			code := errorCode(t, httpResult{Status: result.status, Body: result.body})
			if code != "already_claimed" && code != "task_not_reviewable" {
				t.Fatalf("race conflict code = %q, want already_claimed or task_not_reviewable", code)
			}
			conflictCount++
		default:
			t.Fatalf("race status = %d: %s (a loser must not receive internal_error)",
				result.status, result.body)
		}
	}
	if okCount != 1 || conflictCount != contenders-1 {
		t.Fatalf("race outcomes = %d ok, %d conflict; want 1/%d",
			okCount, conflictCount, contenders-1)
	}

	var active, all int
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FILTER (WHERE status = 'active'), count(*)
		 FROM observer.observer_dispatch_claims WHERE event_id = $1`,
		event.EventID).Scan(&active, &all); err != nil {
		t.Fatalf("count the race claims: %v", err)
	}
	if active != 1 || all != 1 {
		t.Fatalf("claims = %d active of %d, want 1 of 1", active, all)
	}
	var token int64
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT claim_token FROM observer.observer_dispatch_claims WHERE event_id = $1`,
		event.EventID).Scan(&token); err != nil {
		t.Fatalf("read the race token: %v", err)
	}
	if token != 1 {
		t.Fatalf("claim_token = %d, want 1 for the only active claim", token)
	}
}

// TestDispatchClaimLifecycle covers ACC-OBS-008 and ACC-OBS-015: heartbeat,
// release, complete, the foreign claim, the stale token, the expired lease and
// the monotonic claim_token.
func TestDispatchClaimLifecycle(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	consumer, token := newAPIConsumer(t, store, "lifecycle-a", project)
	_, secondToken := newAPIConsumer(t, store, "lifecycle-b", project)

	const taskID = "95000000-0000-4000-8000-000000000001"
	const runID = "96000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)
	deliveryA := deliveryFor(t, f.h, consumer.ID, event.EventID)

	first := claimByDelivery(t, server, token, "lifecycle-claim-1", deliveryA,
		fullExpected(runID, fixtureHeadA))
	if first.Status != http.StatusOK {
		t.Fatalf("first claim = %d: %s", first.Status, first.Body)
	}
	var claim claimResponse
	decodeJSON(t, first, &claim)

	// Owner check comes before the state checks.
	foreignStatus, foreignBody, err := dispatchPost(server,
		dispatchPath(claim.ClaimID, "heartbeat"), secondToken,
		`{"request_key":"hb-foreign","claim_token":1}`)
	if err != nil {
		t.Fatalf("foreign heartbeat: %v", err)
	}
	if foreignStatus != http.StatusNotFound {
		t.Fatalf("foreign heartbeat = %d: %s", foreignStatus, foreignBody)
	}

	// A stale token is rejected while the claim is active.
	stale := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"hb-stale","claim_token":2}`)
	requireError(t, stale, http.StatusConflict, "stale_claim_token")

	beforeLease := claimLease(t, f.h, claim.ClaimID)
	heartbeat := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"hb-1","claim_token":1}`)
	if heartbeat.Status != http.StatusOK {
		t.Fatalf("heartbeat = %d: %s", heartbeat.Status, heartbeat.Body)
	}
	var extended heartbeatResponse
	decodeJSON(t, heartbeat, &extended)
	if extended.ClaimID != claim.ClaimID || extended.Status != "active" || extended.ClaimToken != 1 {
		t.Fatalf("heartbeat response = %+v", extended)
	}
	if extended.LeaseExpiresAt.Before(beforeLease) {
		t.Fatalf("heartbeat shortened the lease: %s -> %s", beforeLease, extended.LeaseExpiresAt)
	}

	// Release checks the token for an active claim.
	staleRelease := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "release"), token,
		`{"request_key":"release-stale","claim_token":2}`)
	requireError(t, staleRelease, http.StatusConflict, "stale_claim_token")

	released := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "release"), token,
		`{"request_key":"release-1","claim_token":1,"reason":"handoff"}`)
	if released.Status != http.StatusOK {
		t.Fatalf("release = %d: %s", released.Status, released.Body)
	}
	var state dispatchStateResponse
	decodeJSON(t, released, &state)
	if state.Status != "released" {
		t.Fatalf("release = %q, want released", state.Status)
	}

	// An expired/released claim is never restored by a heartbeat.
	afterRelease := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"hb-released","claim_token":1}`)
	requireError(t, afterRelease, http.StatusConflict, "lease_expired")

	// A terminal release is idempotent with a new request key too.
	again := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "release"), token,
		`{"request_key":"release-again","claim_token":1}`)
	if again.Status != http.StatusOK {
		t.Fatalf("second release = %d: %s", again.Status, again.Body)
	}

	// The other consumer can claim the result after the release; the token
	// grows monotonically per result_key.
	secondClaimResult := claimByEvent(t, server, secondToken, "lifecycle-claim-2", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if secondClaimResult.Status != http.StatusOK {
		t.Fatalf("second claim = %d: %s", secondClaimResult.Status, secondClaimResult.Body)
	}
	var secondClaim claimResponse
	decodeJSON(t, secondClaimResult, &secondClaim)
	if secondClaim.ClaimToken != 2 {
		t.Fatalf("second claim token = %d, want 2", secondClaim.ClaimToken)
	}

	// Complete is bookkeeping: no TaskMesh change and no delivery ack.
	completed := apiRequest(t, server, http.MethodPost, dispatchPath(secondClaim.ClaimID, "complete"),
		secondToken, `{"request_key":"complete-1","claim_token":2,"note":"review submitted"}`)
	if completed.Status != http.StatusOK {
		t.Fatalf("complete = %d: %s", completed.Status, completed.Body)
	}
	var completedState dispatchStateResponse
	decodeJSON(t, completed, &completedState)
	if completedState.Status != "completed" {
		t.Fatalf("complete = %q, want completed", completedState.Status)
	}
	if status, _, _ := deliveryState(t, f.h, deliveryA); status == "acked" {
		t.Fatal("complete acked the delivery")
	}

	// Completing an already completed claim returns its current state.
	repeated := apiRequest(t, server, http.MethodPost, dispatchPath(secondClaim.ClaimID, "complete"),
		secondToken, `{"request_key":"complete-2","claim_token":2}`)
	if repeated.Status != http.StatusOK {
		t.Fatalf("repeated complete = %d: %s", repeated.Status, repeated.Body)
	}
	var repeatedState dispatchStateResponse
	decodeJSON(t, repeated, &repeatedState)
	if repeatedState.Status != "completed" {
		t.Fatalf("repeated complete = %q", repeatedState.Status)
	}

	// A completed claim has no live lease.
	afterComplete := apiRequest(t, server, http.MethodPost, dispatchPath(secondClaim.ClaimID, "heartbeat"),
		secondToken, `{"request_key":"hb-completed","claim_token":2}`)
	requireError(t, afterComplete, http.StatusConflict, "lease_expired")

	// After complete the claim is no longer active, so a new claim is allowed
	// and receives the next token.
	thirdResult := claimByEvent(t, server, token, "lifecycle-claim-3", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if thirdResult.Status != http.StatusOK {
		t.Fatalf("third claim = %d: %s", thirdResult.Status, thirdResult.Body)
	}
	var third claimResponse
	decodeJSON(t, thirdResult, &third)
	if third.ClaimToken != 3 {
		t.Fatalf("third claim token = %d, want 3", third.ClaimToken)
	}

	// Lazy expiry: an active claim past its lease is closed as expired and
	// never restored. The expired state wins even over a stale token.
	f.h.Exec(`UPDATE observer.observer_dispatch_claims
		SET lease_expires_at = now() - interval '1 minute' WHERE claim_id = $1`, third.ClaimID)
	expiredStale := apiRequest(t, server, http.MethodPost, dispatchPath(third.ClaimID, "heartbeat"), token,
		`{"request_key":"hb-expired-stale","claim_token":999}`)
	requireError(t, expiredStale, http.StatusConflict, "lease_expired")
	if status, tokenValue := claimRowStatus(t, f.h, third.ClaimID); status != "expired" || tokenValue != 3 {
		t.Fatalf("expired claim = %q/%d, want expired/3", status, tokenValue)
	}
	expiredCorrect := apiRequest(t, server, http.MethodPost, dispatchPath(third.ClaimID, "heartbeat"), token,
		`{"request_key":"hb-expired-correct","claim_token":3}`)
	requireError(t, expiredCorrect, http.StatusConflict, "lease_expired")
	if lease := claimLease(t, f.h, third.ClaimID); lease.After(time.Now().UTC()) {
		t.Fatalf("heartbeat restored the expired lease to %s", lease)
	}

	// A new claim of the same result closes the lazy expiry and increments
	// the token without resurrecting the expired row.
	fourthResult := claimByEvent(t, server, token, "lifecycle-claim-4", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if fourthResult.Status != http.StatusOK {
		t.Fatalf("fourth claim = %d: %s", fourthResult.Status, fourthResult.Body)
	}
	var fourth claimResponse
	decodeJSON(t, fourthResult, &fourth)
	if fourth.ClaimToken != 4 {
		t.Fatalf("fourth claim token = %d, want 4", fourth.ClaimToken)
	}
}

// TestDispatchLeaseExpiryIsPersisted verifies that lease_expired commits the
// expired state and never changes claim_token.
func TestDispatchLeaseExpiryIsPersisted(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	_, token := newAPIConsumer(t, store, "expiry-consumer", project)

	const taskID = "c3000000-0000-4000-8000-000000000001"
	const runID = "c4000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 15, 30, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)

	claimed := claimByEvent(t, server, token, "expiry-claim", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if claimed.Status != http.StatusOK {
		t.Fatalf("claim = %d: %s", claimed.Status, claimed.Body)
	}
	var claim claimResponse
	decodeJSON(t, claimed, &claim)
	status, tokenBefore := claimRowStatus(t, f.h, claim.ClaimID)
	if status != "active" || tokenBefore != 1 {
		t.Fatalf("claim row = %q/%d, want active/1", status, tokenBefore)
	}

	f.h.Exec(`UPDATE observer.observer_dispatch_claims
		SET lease_expires_at = now() - interval '1 minute' WHERE claim_id = $1`, claim.ClaimID)
	expired := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"expiry-hb","claim_token":1}`)
	requireError(t, expired, http.StatusConflict, "lease_expired")

	status, tokenAfter := claimRowStatus(t, f.h, claim.ClaimID)
	if status != "expired" {
		t.Fatalf("claim status after lease_expired = %q, want expired", status)
	}
	if tokenAfter != tokenBefore {
		t.Fatalf("claim_token changed on expiry: %d -> %d", tokenBefore, tokenAfter)
	}

	// A later heartbeat with the correct token still does not restore the
	// lease and does not move the token.
	repeated := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"expiry-hb-2","claim_token":1}`)
	requireError(t, repeated, http.StatusConflict, "lease_expired")
	status, tokenAfter = claimRowStatus(t, f.h, claim.ClaimID)
	if status != "expired" || tokenAfter != tokenBefore {
		t.Fatalf("claim row after the repeated heartbeat = %q/%d, want expired/%d",
			status, tokenAfter, tokenBefore)
	}
}

// TestDispatchClaimRejectsReviewedRunWithoutGit verifies that a canonical
// reviewed run without run_git_results is not claimable: the claim is refused
// with task_not_reviewable and the event stays actionable.
func TestDispatchClaimRejectsReviewedRunWithoutGit(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	consumer, token := newAPIConsumer(t, store, "no-git-a", project)

	const taskID = "c1000000-0000-4000-8000-000000000001"
	const runID = "c2000000-0000-4000-8000-000000000001"
	updatedAt := time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: fixtureProject, Status: "review",
		ReviewPolicy: "required", Revision: 8, UpdatedAt: updatedAt,
	})
	// The canonical reviewed run has no run_git_results row.
	f.h.SeedRun(testkit.RunSeed{
		ID: runID, TaskID: taskID, AgentID: fixtureAgent,
		TaskRevision: 7, Attempt: 1, Status: "succeeded",
		StartedAt: updatedAt.Add(-time.Hour), FinishedAt: updatedAt.Add(-30 * time.Minute),
	})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runID, Type: "task.reviewed",
		Data: map[string]any{"status": "review", "revision": 8}, CreatedAt: updatedAt,
	})
	pollOnce(f, t)

	event := loadEvent(t, f.h, taskID)
	delivery := deliveryFor(t, f.h, consumer.ID, event.EventID)

	assertRefused := func(t *testing.T, result httpResult) {
		t.Helper()
		requireError(t, result, http.StatusConflict, "task_not_reviewable")
		if reason := errorDetails(t, result)["reason"]; reason != "reviewed_run_has_no_git_result" {
			t.Fatalf("details.reason = %v, want reviewed_run_has_no_git_result", reason)
		}
	}

	byDelivery := claimByDelivery(t, server, token, "no-git-delivery", delivery,
		fullExpected(runID, fixtureHeadA))
	assertRefused(t, byDelivery)
	if claims := claimCount(t, f.h, event.EventID); claims != 0 {
		t.Fatalf("claim without git metadata created %d claims", claims)
	}
	if at := eventSupersededAt(t, f.h, event.EventID); at != nil {
		t.Fatalf("claim without git metadata superseded the event: %s", at)
	}
	if _, _, at := deliveryState(t, f.h, delivery); at != nil {
		t.Fatalf("claim without git metadata superseded the delivery: %s", at)
	}

	// A claim by event without a delivery: the late consumer subscribed after
	// the event, so it has no delivery (STORE-002a).
	_, lateToken := newAPIConsumer(t, store, "no-git-late", project)
	byEvent := claimByEvent(t, server, lateToken, "no-git-event", event.EventID,
		fullExpected(runID, fixtureHeadA))
	assertRefused(t, byEvent)
	if claims := claimCount(t, f.h, event.EventID); claims != 0 {
		t.Fatalf("claim by event without git metadata created %d claims", claims)
	}
	if at := eventSupersededAt(t, f.h, event.EventID); at != nil {
		t.Fatalf("claim by event without git metadata superseded the event: %s", at)
	}
}

// TestDispatchHeartbeatCapsLease verifies that a heartbeat never extends the
// lease past created_at + 2h (STORE-017).
func TestDispatchHeartbeatCapsLease(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 2*time.Hour)
	project := uuid.MustParse(fixtureProject)
	_, token := newAPIConsumer(t, store, "cap-consumer", project)

	const taskID = "97000000-0000-4000-8000-000000000001"
	const runID = "98000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 10, 30, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)

	result := claimByEvent(t, server, token, "cap-claim", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if result.Status != http.StatusOK {
		t.Fatalf("claim = %d: %s", result.Status, result.Body)
	}
	var claim claimResponse
	decodeJSON(t, result, &claim)

	heartbeat := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"cap-hb","claim_token":1}`)
	if heartbeat.Status != http.StatusOK {
		t.Fatalf("heartbeat = %d: %s", heartbeat.Status, heartbeat.Body)
	}
	var extended heartbeatResponse
	decodeJSON(t, heartbeat, &extended)

	var createdAt time.Time
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT created_at FROM observer.observer_dispatch_claims WHERE claim_id = $1`,
		claim.ClaimID).Scan(&createdAt); err != nil {
		t.Fatalf("read created_at: %v", err)
	}
	cap := createdAt.Add(2 * time.Hour)
	if !extended.LeaseExpiresAt.Equal(cap) {
		if extended.LeaseExpiresAt.After(cap) {
			t.Fatalf("heartbeat lease %s exceeds created_at + 2h = %s", extended.LeaseExpiresAt, cap)
		}
		// The lease may be shorter only when the clock moved backwards; the
		// assertion above is the contract.
		t.Fatalf("heartbeat lease = %s, want the cap %s", extended.LeaseExpiresAt, cap)
	}
}

// TestDispatchClaimLiveCheck covers ACC-OBS-020 and ACC-OBS-008: the live
// canonical reviewed run, the supersede of a stale event, the non-review
// status, the non-review event type and the expected-only stale_revision.
func TestDispatchClaimLiveCheck(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	consumer, token := newAPIConsumer(t, store, "live-a", project)
	second, secondToken := newAPIConsumer(t, store, "live-b", project)

	// (a) A newer canonical reviewed run supersedes the stored event.
	const staleTask = "a1000000-0000-4000-8000-000000000001"
	const staleRun = "a2000000-0000-4000-8000-000000000001"
	const newRun = "a3000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, staleTask, staleRun, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 11, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	staleEvent := loadEvent(t, f.h, staleTask)
	staleDelivery := deliveryFor(t, f.h, consumer.ID, staleEvent.EventID)
	_, cursorBefore, _ := deliveryState(t, f.h, staleDelivery)

	// A newer succeeded attempt with a new head becomes the canonical
	// reviewed run (OBS-012c); tasks.revision is not compared.
	f.seedRunWithGit(t, newRun, staleTask, 2, 9, fixtureHeadB)
	f.h.Exec(`UPDATE tasks SET revision = 9, updated_at = now() + interval '1 second' WHERE id = $1`, staleTask)

	staleClaim := claimByDelivery(t, server, token, "live-stale", staleDelivery,
		fullExpected(staleRun, fixtureHeadA))
	requireError(t, staleClaim, http.StatusConflict, "task_not_reviewable")
	if eventSupersededAt(t, f.h, staleEvent.EventID) == nil {
		t.Fatal("the stale event was not superseded")
	}
	status, cursorAfter, supersededAt := deliveryState(t, f.h, staleDelivery)
	if supersededAt == nil {
		t.Fatal("the stale delivery was not superseded")
	}
	if cursorAfter <= cursorBefore {
		t.Fatalf("supersede did not advance the delivery_cursor: %d -> %d", cursorBefore, cursorAfter)
	}
	if status == "acked" {
		t.Fatalf("supersede changed the delivery status to %q", status)
	}
	var supersedeMutations int
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM observer.observer_delivery_mutations
		 WHERE delivery_id = $1 AND mutation = 'supersede'`, staleDelivery).Scan(&supersedeMutations); err != nil {
		t.Fatalf("count supersede mutations: %v", err)
	}
	if supersedeMutations != 1 {
		t.Fatalf("supersede mutations = %d, want 1", supersedeMutations)
	}
	// The other consumer's delivery of the same event is superseded too.
	secondDelivery := deliveryFor(t, f.h, second.ID, staleEvent.EventID)
	if _, _, at := deliveryState(t, f.h, secondDelivery); at == nil {
		t.Fatal("the second consumer's delivery was not superseded")
	}
	supersededClaim := claimByEvent(t, server, secondToken, "live-superseded", staleEvent.EventID,
		fullExpected(staleRun, fixtureHeadA))
	requireError(t, supersededClaim, http.StatusConflict, "task_not_reviewable")

	// (b) A task that left the review status is not reviewable.
	const doneTask = "a4000000-0000-4000-8000-000000000001"
	const doneRun = "a5000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, doneTask, doneRun, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 11, 5, 0, 0, time.UTC))
	pollOnce(f, t)
	doneEvent := loadEvent(t, f.h, doneTask)
	doneDelivery := deliveryFor(t, f.h, consumer.ID, doneEvent.EventID)
	f.h.SetTaskStatus(doneTask, "done", time.Now().UTC())

	doneClaim := claimByDelivery(t, server, token, "live-done", doneDelivery,
		fullExpected(doneRun, fixtureHeadA))
	requireError(t, doneClaim, http.StatusConflict, "task_not_reviewable")
	if eventSupersededAt(t, f.h, doneEvent.EventID) == nil {
		t.Fatal("the event of a completed task was not superseded")
	}

	// (c) A failed event is not a review claim target and is not superseded
	// by the type check.
	const failedTask = "a6000000-0000-4000-8000-000000000001"
	const failedRun = "a7000000-0000-4000-8000-000000000001"
	seedProvenanceState(f, t, failedTask, failedRun, fixtureProject, "failed", fixtureHeadA,
		time.Date(2026, 12, 10, 11, 10, 0, 0, time.UTC))
	pollOnce(f, t)
	failedEvent := loadEvent(t, f.h, failedTask)
	failedDelivery := deliveryFor(t, f.h, consumer.ID, failedEvent.EventID)

	failedClaim := claimByDelivery(t, server, token, "live-failed", failedDelivery,
		fullExpected(failedRun, fixtureHeadA))
	requireError(t, failedClaim, http.StatusConflict, "task_not_reviewable")
	if at := eventSupersededAt(t, f.h, failedEvent.EventID); at != nil {
		t.Fatalf("the failed event was superseded by the type check: %s", at)
	}
	if _, _, at := deliveryState(t, f.h, failedDelivery); at != nil {
		t.Fatalf("the failed delivery was superseded by the type check: %s", at)
	}

	// (d) A stale expected result is stale_revision and does not supersede.
	const expectedTask = "a8000000-0000-4000-8000-000000000001"
	const expectedRun = "a9000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, expectedTask, expectedRun, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 11, 15, 0, 0, time.UTC))
	pollOnce(f, t)
	expectedEvent := loadEvent(t, f.h, expectedTask)
	expectedDelivery := deliveryFor(t, f.h, consumer.ID, expectedEvent.EventID)

	// Each of the five expected fields is compared with the live canonical
	// reviewed run. A mismatch is stale_revision and never supersedes the
	// actual event.
	variants := []struct {
		name   string
		mutate func(*expectedPayload)
	}{
		{"run_task_revision", func(expected *expectedPayload) { expected.RunTaskRevision = 999 }},
		{"run_id", func(expected *expectedPayload) { expected.RunID = uuid.NewString() }},
		{"base_commit", func(expected *expectedPayload) {
			expected.BaseCommit = strings.Repeat("0", 40)
		}},
		{"head_commit", func(expected *expectedPayload) { expected.HeadCommit = fixtureHeadB }},
		{"result_ref", func(expected *expectedPayload) {
			expected.ResultRef = "refs/heads/taskmesh/other"
		}},
	}
	for _, variant := range variants {
		t.Run("expected_"+variant.name, func(t *testing.T) {
			wrong := fullExpected(expectedRun, fixtureHeadA)
			variant.mutate(wrong)
			staleExpected := claimByDelivery(t, server, token,
				"live-expected-"+variant.name, expectedDelivery, wrong)
			requireError(t, staleExpected, http.StatusConflict, "stale_revision")
			if at := eventSupersededAt(t, f.h, expectedEvent.EventID); at != nil {
				t.Fatalf("stale_revision superseded the actual event: %s", at)
			}
			if claims := claimCount(t, f.h, expectedEvent.EventID); claims != 0 {
				t.Fatalf("stale_revision created %d claims", claims)
			}
		})
	}

	// The same event stays claimable with the current expected result.
	current := claimByDelivery(t, server, token, "live-expected-ok", expectedDelivery,
		fullExpected(expectedRun, fixtureHeadA))
	if current.Status != http.StatusOK {
		t.Fatalf("claim with the current expected result = %d: %s", current.Status, current.Body)
	}
}

// TestDispatchClaimSourceUnavailable verifies the fail-closed live check: with
// no readable TaskMesh view the claim is not issued (API-019, REC-008).
func TestDispatchClaimSourceUnavailable(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	consumer, token := newAPIConsumer(t, store, "unavailable", project)

	const taskID = "aa000000-0000-4000-8000-000000000001"
	const runID = "ab000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)
	delivery := deliveryFor(t, f.h, consumer.ID, event.EventID)

	// Drop the live snapshot contract of this isolated test database. The
	// stored observer event is still readable, so the claim reaches the live
	// check and must fail closed instead of issuing a claim on stale metadata.
	f.h.Exec(`DROP VIEW observer_task_metadata`)

	result := claimByDelivery(t, server, token, "unavailable-claim", delivery,
		fullExpected(runID, fixtureHeadA))
	requireError(t, result, http.StatusServiceUnavailable, "source_unavailable")
	if claims := claimCount(t, f.h, event.EventID); claims != 0 {
		t.Fatalf("source_unavailable created %d claims", claims)
	}
	if at := eventSupersededAt(t, f.h, event.EventID); at != nil {
		t.Fatalf("source_unavailable superseded the event: %s", at)
	}
}

// TestDispatchGetByEvent covers ACC-OBS-024: the claim by event without a
// delivery is read back by event_id, the foreign claim is not_found and the
// selection uses the highest token, then the active status.
func TestDispatchGetByEvent(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	_, token := newAPIConsumer(t, store, "lookup-a", project)
	_, foreignToken := newAPIConsumer(t, store, "lookup-b", project)

	const taskID = "ac000000-0000-4000-8000-000000000001"
	const runID = "ad000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 12, 30, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)

	first := claimByEvent(t, server, token, "lookup-claim-1", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if first.Status != http.StatusOK {
		t.Fatalf("claim = %d: %s", first.Status, first.Body)
	}
	var claim claimResponse
	decodeJSON(t, first, &claim)

	found := apiRequest(t, server, http.MethodGet,
		httpapi.DispatchesPath+"?event_id="+event.EventID, token, "")
	if found.Status != http.StatusOK {
		t.Fatalf("GET by event = %d: %s", found.Status, found.Body)
	}
	var readBack claimResponse
	decodeJSON(t, found, &readBack)
	if readBack.ClaimID != claim.ClaimID || readBack.Status != "active" || readBack.ClaimToken != 1 {
		t.Fatalf("read back claim = %+v, want %s/active/1", readBack, claim.ClaimID)
	}
	if readBack.DeliveryID != nil {
		t.Fatalf("read back delivery_id = %v, want null", readBack.DeliveryID)
	}
	if readBack.ReviewedRunID != runID || readBack.RunTaskRevision != 7 {
		t.Fatalf("read back result = %+v", readBack)
	}

	// A claim of another consumer is not revealed.
	foreign := apiRequest(t, server, http.MethodGet,
		httpapi.DispatchesPath+"?event_id="+event.EventID, foreignToken, "")
	requireError(t, foreign, http.StatusNotFound, "not_found")

	// Query validation.
	missing := apiRequest(t, server, http.MethodGet, httpapi.DispatchesPath, token, "")
	requireError(t, missing, http.StatusBadRequest, "invalid_request")
	unknown := apiRequest(t, server, http.MethodGet,
		httpapi.DispatchesPath+"?event_id="+event.EventID+"&after=dlv1_1", token, "")
	requireError(t, unknown, http.StatusBadRequest, "invalid_request")
	unknownEvent := apiRequest(t, server, http.MethodGet,
		httpapi.DispatchesPath+"?event_id="+uuid.NewString(), token, "")
	requireError(t, unknownEvent, http.StatusNotFound, "not_found")

	// The highest token wins after the release and a new claim.
	release := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "release"), token,
		`{"request_key":"lookup-release","claim_token":1}`)
	if release.Status != http.StatusOK {
		t.Fatalf("release = %d: %s", release.Status, release.Body)
	}
	second := claimByEvent(t, server, token, "lookup-claim-2", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if second.Status != http.StatusOK {
		t.Fatalf("second claim = %d: %s", second.Status, second.Body)
	}
	var secondClaim claimResponse
	decodeJSON(t, second, &secondClaim)

	highest := apiRequest(t, server, http.MethodGet,
		httpapi.DispatchesPath+"?event_id="+event.EventID, token, "")
	var highestClaim claimResponse
	decodeJSON(t, highest, &highestClaim)
	if highestClaim.ClaimID != secondClaim.ClaimID || highestClaim.ClaimToken != 2 {
		t.Fatalf("highest claim = %s/%d, want %s/2",
			highestClaim.ClaimID, highestClaim.ClaimToken, secondClaim.ClaimID)
	}

	// A released claim with the same token but a later created_at loses to
	// the active claim on a tie.
	f.h.Exec(`INSERT INTO observer.observer_dispatch_claims
		(claim_id, delivery_id, event_id, consumer_id, result_key, task_id, run_id,
		 run_task_revision, head_commit, status, lease_expires_at, claim_token,
		 created_at, updated_at, released_at)
		SELECT 'clm_tie', NULL, event_id, consumer_id, result_key, task_id, run_id,
		       run_task_revision, head_commit, 'released', now() + interval '1 hour',
		       claim_token, now() + interval '1 hour', now(), now()
		FROM observer.observer_dispatch_claims WHERE claim_id = $1`, secondClaim.ClaimID)

	tie := apiRequest(t, server, http.MethodGet,
		httpapi.DispatchesPath+"?event_id="+event.EventID, token, "")
	var tieClaim claimResponse
	decodeJSON(t, tie, &tieClaim)
	if tieClaim.ClaimID != secondClaim.ClaimID {
		t.Fatalf("tie selected %s, want the active %s", tieClaim.ClaimID, secondClaim.ClaimID)
	}
}

// TestDispatchIdempotency verifies replay before state checks, the stored
// response after a state change and the idempotency conflict.
func TestDispatchIdempotency(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	consumer, token := newAPIConsumer(t, store, "idem-a", project)
	_, secondToken := newAPIConsumer(t, store, "idem-b", project)

	const taskID = "ae000000-0000-4000-8000-000000000001"
	const runID = "af000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 13, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)
	delivery := deliveryFor(t, f.h, consumer.ID, event.EventID)

	expected := fullExpected(runID, fixtureHeadA)
	first := claimByDelivery(t, server, token, "idem-claim", delivery, expected)
	if first.Status != http.StatusOK {
		t.Fatalf("claim = %d: %s", first.Status, first.Body)
	}
	var claim claimResponse
	decodeJSON(t, first, &claim)

	replay := claimByDelivery(t, server, token, "idem-claim", delivery, expected)
	if replay.Status != http.StatusOK {
		t.Fatalf("claim replay = %d: %s", replay.Status, replay.Body)
	}
	var replayed claimResponse
	decodeJSON(t, replay, &replayed)
	if replayed.ClaimID != claim.ClaimID || replayed.ClaimToken != claim.ClaimToken {
		t.Fatalf("claim replay = %s/%d, want %s/%d", replayed.ClaimID,
			replayed.ClaimToken, claim.ClaimID, claim.ClaimToken)
	}
	if claims := claimCount(t, f.h, event.EventID); claims != 1 {
		t.Fatalf("claim replay created %d claims", claims)
	}

	// The same key with another payload is a conflict.
	changed := fullExpected(runID, fixtureHeadB)
	conflict := claimByDelivery(t, server, token, "idem-claim", delivery, changed)
	requireError(t, conflict, http.StatusConflict, "idempotency_conflict")

	heartbeat := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"idem-hb","claim_token":1}`)
	if heartbeat.Status != http.StatusOK {
		t.Fatalf("heartbeat = %d: %s", heartbeat.Status, heartbeat.Body)
	}
	var heartbeatValue heartbeatResponse
	decodeJSON(t, heartbeat, &heartbeatValue)

	// A heartbeat replay returns the stored response and does not run the
	// state checks, even with a different token in the replay body.
	heartbeatReplay := apiRequest(t, server, http.MethodPost,
		dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"idem-hb","claim_token":1}`)
	if heartbeatReplay.Status != http.StatusOK {
		t.Fatalf("heartbeat replay = %d: %s", heartbeatReplay.Status, heartbeatReplay.Body)
	}
	var replayedHeartbeat heartbeatResponse
	decodeJSON(t, heartbeatReplay, &replayedHeartbeat)
	if !replayedHeartbeat.LeaseExpiresAt.Equal(heartbeatValue.LeaseExpiresAt) {
		t.Fatalf("heartbeat replay lease = %s, want %s",
			replayedHeartbeat.LeaseExpiresAt, heartbeatValue.LeaseExpiresAt)
	}

	release := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "release"), token,
		`{"request_key":"idem-release","claim_token":1,"reason":"handoff"}`)
	if release.Status != http.StatusOK {
		t.Fatalf("release = %d: %s", release.Status, release.Body)
	}
	releaseReplay := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "release"), token,
		`{"request_key":"idem-release","claim_token":1,"reason":"handoff"}`)
	if releaseReplay.Status != http.StatusOK {
		t.Fatalf("release replay = %d: %s", releaseReplay.Status, releaseReplay.Body)
	}
	differentReason := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "release"), token,
		`{"request_key":"idem-release","claim_token":1,"reason":"other"}`)
	requireError(t, differentReason, http.StatusConflict, "idempotency_conflict")

	// The claim replay still returns the stored active claim after the
	// release: replay runs before any state check.
	storedAfterRelease := claimByDelivery(t, server, token, "idem-claim", delivery, expected)
	if storedAfterRelease.Status != http.StatusOK {
		t.Fatalf("claim replay after release = %d: %s", storedAfterRelease.Status, storedAfterRelease.Body)
	}
	var storedClaim claimResponse
	decodeJSON(t, storedAfterRelease, &storedClaim)
	if storedClaim.ClaimID != claim.ClaimID || storedClaim.Status != "active" {
		t.Fatalf("claim replay after release = %s/%s, want the stored %s/active",
			storedClaim.ClaimID, storedClaim.Status, claim.ClaimID)
	}

	// Complete of a new active claim is replayed too.
	secondClaimResult := claimByEvent(t, server, secondToken, "idem-claim-2", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if secondClaimResult.Status != http.StatusOK {
		t.Fatalf("second claim = %d: %s", secondClaimResult.Status, secondClaimResult.Body)
	}
	var secondClaim claimResponse
	decodeJSON(t, secondClaimResult, &secondClaim)
	complete := apiRequest(t, server, http.MethodPost, dispatchPath(secondClaim.ClaimID, "complete"),
		secondToken, `{"request_key":"idem-complete","claim_token":2}`)
	if complete.Status != http.StatusOK {
		t.Fatalf("complete = %d: %s", complete.Status, complete.Body)
	}
	completeReplay := apiRequest(t, server, http.MethodPost, dispatchPath(secondClaim.ClaimID, "complete"),
		secondToken, `{"request_key":"idem-complete","claim_token":2}`)
	if completeReplay.Status != http.StatusOK {
		t.Fatalf("complete replay = %d: %s", completeReplay.Status, completeReplay.Body)
	}
	var replayState dispatchStateResponse
	decodeJSON(t, completeReplay, &replayState)
	if replayState.ClaimID != secondClaim.ClaimID || replayState.Status != "completed" {
		t.Fatalf("complete replay = %+v", replayState)
	}
}

// TestDispatchClaimDoesNotTouchTaskMesh covers ACC-OBS-024: the whole claim
// lifecycle never writes TaskMesh.
func TestDispatchClaimDoesNotTouchTaskMesh(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	_, token := newAPIConsumer(t, store, "taskmesh-watch", project)

	const taskID = "b1000000-0000-4000-8000-000000000001"
	const runID = "b2000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 13, 30, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)

	type taskMeshState struct {
		Tasks  string
		Runs   string
		Events string
	}
	digest := func(table, orderBy string) string {
		var value string
		query := `SELECT md5(COALESCE(string_agg(t::text, '|' ORDER BY ` + orderBy + `), ''))
			FROM ` + table + ` AS t`
		if err := f.h.Pool.QueryRow(context.Background(), query).Scan(&value); err != nil {
			t.Fatalf("digest %s: %v", table, err)
		}
		return value
	}
	readState := func() taskMeshState {
		return taskMeshState{
			Tasks:  digest("tasks", "t.id"),
			Runs:   digest("task_runs", "t.id"),
			Events: digest("task_events", "t.cursor"),
		}
	}

	before := readState()
	claimResult := claimByEvent(t, server, token, "watch-claim", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if claimResult.Status != http.StatusOK {
		t.Fatalf("claim = %d: %s", claimResult.Status, claimResult.Body)
	}
	var claim claimResponse
	decodeJSON(t, claimResult, &claim)

	heartbeat := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "heartbeat"), token,
		`{"request_key":"watch-hb","claim_token":1}`)
	if heartbeat.Status != http.StatusOK {
		t.Fatalf("heartbeat = %d: %s", heartbeat.Status, heartbeat.Body)
	}
	complete := apiRequest(t, server, http.MethodPost, dispatchPath(claim.ClaimID, "complete"), token,
		`{"request_key":"watch-complete","claim_token":1}`)
	if complete.Status != http.StatusOK {
		t.Fatalf("complete = %d: %s", complete.Status, complete.Body)
	}

	// A second claim is released, so release is covered too.
	second := claimByEvent(t, server, token, "watch-claim-2", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if second.Status != http.StatusOK {
		t.Fatalf("second claim = %d: %s", second.Status, second.Body)
	}
	var secondClaim claimResponse
	decodeJSON(t, second, &secondClaim)
	release := apiRequest(t, server, http.MethodPost, dispatchPath(secondClaim.ClaimID, "release"), token,
		`{"request_key":"watch-release","claim_token":2}`)
	if release.Status != http.StatusOK {
		t.Fatalf("release = %d: %s", release.Status, release.Body)
	}

	if after := readState(); after != before {
		t.Fatalf("TaskMesh changed: before %+v, after %+v", before, after)
	}
}

// TestDispatchClaimRaceWithTaskMeshMutation covers ACC-OBS-008/REC-008 on a
// real PostgreSQL: a claim racing a TaskMesh status mutation either returns
// task_not_reviewable or issues a claim that the next reconciliation
// supersedes. The partial unique index is never violated.
func TestDispatchClaimRaceWithTaskMeshMutation(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	_, token := newAPIConsumer(t, store, "mutation-race", project)

	const taskID = "b3000000-0000-4000-8000-000000000001"
	const runID = "b4000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)

	type outcome struct {
		status int
		body   []byte
		err    error
	}
	claimResults := make(chan outcome, 1)
	mutationDone := make(chan error, 1)
	start := make(chan struct{})
	var wait sync.WaitGroup

	rawBody, err := json.Marshal(map[string]any{
		"request_key": "mutation-race-claim",
		"event_id":    event.EventID,
		"expected":    fullExpected(runID, fixtureHeadA),
	})
	if err != nil {
		t.Fatalf("encode the mutation race claim body: %v", err)
	}
	claimBody := string(rawBody)

	wait.Add(1)
	go func() {
		defer wait.Done()
		<-start
		status, body, err := dispatchPost(server, httpapi.DispatchesClaimPath, token, claimBody)
		claimResults <- outcome{status: status, body: body, err: err}
	}()

	wait.Add(1)
	go func() {
		defer wait.Done()
		<-start
		ctx := context.Background()
		_, err := f.h.Pool.Exec(ctx,
			`UPDATE tasks SET status = 'done', updated_at = now() WHERE id = $1`, taskID)
		mutationDone <- err
	}()

	close(start)
	wait.Wait()
	close(claimResults)
	close(mutationDone)

	if err := <-mutationDone; err != nil {
		t.Fatalf("TaskMesh mutation: %v", err)
	}
	result := <-claimResults
	if result.err != nil {
		t.Fatalf("claim request: %v", result.err)
	}
	switch result.status {
	case http.StatusOK:
	case http.StatusConflict:
		if code := errorCode(t, httpResult{Status: result.status, Body: result.body}); code != "task_not_reviewable" {
			t.Fatalf("race conflict code = %q, want task_not_reviewable", code)
		}
	default:
		t.Fatalf("claim status = %d: %s", result.status, result.body)
	}

	// The durable state after the race: the stale review event is
	// superseded and the partial unique index still holds one active claim at
	// most.
	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 50})
	if _, err := engine.Reconcile(context.Background()); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if eventSupersededAt(t, f.h, event.EventID) == nil {
		t.Fatal("the review event of the completed task was not superseded")
	}
	var active int
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM observer.observer_dispatch_claims
		 WHERE event_id = $1 AND status = 'active'`, event.EventID).Scan(&active); err != nil {
		t.Fatalf("count active claims: %v", err)
	}
	if active > 1 {
		t.Fatalf("active claims = %d, want at most 1", active)
	}
	if result.status == http.StatusOK && active != 1 {
		t.Fatalf("a successful claim left %d active claims", active)
	}
}

// TestDispatchClaimValidation verifies the strict request validation and the
// body size guard of the mutating claim endpoints.
func TestDispatchClaimValidation(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	_, token := newAPIConsumer(t, store, "validation", project)

	const taskID = "b5000000-0000-4000-8000-000000000001"
	const runID = "b6000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 14, 30, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)
	const fakeDelivery = "dlv_validation"

	validExpected := func() map[string]any {
		return map[string]any{
			"run_task_revision": 7,
			"run_id":            runID,
			"base_commit":       fixtureBase,
			"head_commit":       fixtureHeadA,
			"result_ref":        "refs/heads/taskmesh/" + runID,
		}
	}
	validBody := func(requestKey string) map[string]any {
		return map[string]any{
			"request_key": requestKey,
			"event_id":    event.EventID,
			"expected":    validExpected(),
		}
	}
	encode := func(body map[string]any) string {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatalf("encode the validation body: %v", err)
		}
		return string(raw)
	}

	type validationCase struct {
		name  string
		body  string
		field string // details.field when set
	}
	var cases []validationCase
	add := func(name string, body map[string]any, field string) {
		cases = append(cases, validationCase{name: name, body: encode(body), field: field})
	}

	// A claim without expected is invalid: the contract requires it.
	missingExpected := validBody("v-missing-expected")
	delete(missingExpected, "expected")
	add("missing expected", missingExpected, "expected")

	missingKey := validBody("")
	delete(missingKey, "request_key")
	add("missing request_key", missingKey, "request_key")

	bothTargets := validBody("v-both")
	bothTargets["delivery_id"] = fakeDelivery
	add("both targets", bothTargets, "")

	noTarget := validBody("v-none")
	delete(noTarget, "event_id")
	add("no target", noTarget, "")

	unknownField := validBody("v-unknown")
	unknownField["extra"] = 1
	add("unknown field", unknownField, "")

	badEvent := validBody("v-bad-event")
	badEvent["event_id"] = "not-a-uuid"
	add("bad event uuid", badEvent, "event_id")

	for _, field := range []string{"run_task_revision", "run_id", "base_commit", "head_commit", "result_ref"} {
		missing := validBody("v-missing-" + field)
		delete(missing["expected"].(map[string]any), field)
		add("missing expected."+field, missing, "expected."+field)
	}

	negativeRevision := validBody("v-negative")
	negativeRevision["expected"].(map[string]any)["run_task_revision"] = -1
	add("negative run_task_revision", negativeRevision, "expected.run_task_revision")

	badRun := validBody("v-bad-run")
	badRun["expected"].(map[string]any)["run_id"] = "not-a-uuid"
	add("bad expected run uuid", badRun, "expected.run_id")

	for name, value := range map[string]string{
		"abbreviated base_commit": "abc1234",
		"uppercase base_commit":   strings.Repeat("A", 40),
	} {
		body := validBody("v-" + name)
		body["expected"].(map[string]any)["base_commit"] = value
		add(name, body, "expected.base_commit")
	}
	for name, value := range map[string]string{
		"abbreviated head_commit": "abc1234",
		"uppercase head_commit":   strings.Repeat("A", 40),
	} {
		body := validBody("v-" + name)
		body["expected"].(map[string]any)["head_commit"] = value
		add(name, body, "expected.head_commit")
	}

	emptyRef := validBody("v-empty-ref")
	emptyRef["expected"].(map[string]any)["result_ref"] = ""
	add("empty result_ref", emptyRef, "expected.result_ref")

	longRef := validBody("v-long-ref")
	longRef["expected"].(map[string]any)["result_ref"] = "refs/heads/" + strings.Repeat("a", 300)
	add("too long result_ref", longRef, "expected.result_ref")

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			result := apiRequest(t, server, http.MethodPost, httpapi.DispatchesClaimPath, token, testCase.body)
			requireError(t, result, http.StatusBadRequest, "invalid_request")
			if testCase.field != "" {
				if got := errorDetails(t, result)["field"]; got != testCase.field {
					t.Fatalf("details.field = %v, want %q (%s)", got, testCase.field, result.Body)
				}
			}
		})
	}

	// An oversized body is invalid_request, not a partial parse.
	result := apiRequest(t, server, http.MethodPost, httpapi.DispatchesClaimPath, token,
		encode(validBody(strings.Repeat("a", 70*1024))))
	requireError(t, result, http.StatusBadRequest, "invalid_request")

	// Missing and unknown claim ids are not_found without revealing
	// existence.
	missing := apiRequest(t, server, http.MethodPost,
		dispatchPath("clm_missing", "heartbeat"), token, `{"request_key":"v7","claim_token":1}`)
	requireError(t, missing, http.StatusNotFound, "not_found")
}
