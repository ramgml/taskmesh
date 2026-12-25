//go:build integration

package observer_test

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"gopkg.in/yaml.v3"

	observerauth "github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/httpapi"
	"github.com/taskmesh/taskmesh/internal/observer/reconcile"
	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
	"github.com/taskmesh/taskmesh/internal/ratelimit"
)

// startAPI builds the public listener handler against the fixture database.
func startAPI(t *testing.T, f *observerFixture, logger *slog.Logger) (*httptest.Server, *observerauth.Store) {
	t.Helper()

	store := runtimeStore(t, f.h, logger)
	apiStore := obspostgres.NewAPI(f.h.Pool, "public")
	handler := httpapi.NewPublicHandler(httpapi.PublicOptions{
		Auth: store,
		Snapshots: snapshots.New(f.h.Pool, snapshots.Options{
			Schema: "public",
			TTL:    time.Hour,
			Enrich: apiStore.Enrich,
		}),
		Deliveries: apiStore,
		Logger:     logger,
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server, store
}

// newAPIConsumer creates a consumer with an explicit allowlist and a
// review_ready subscription for every project.
func newAPIConsumer(t *testing.T, store *observerauth.Store, name string,
	projects ...uuid.UUID) (observerauth.Consumer, string) {
	t.Helper()

	subscriptions := make([]observerauth.SubscriptionOptions, 0, len(projects))
	for _, project := range projects {
		subscriptions = append(subscriptions, observerauth.SubscriptionOptions{
			ProjectID:  project,
			EventTypes: observerauth.DefaultEventTypes,
		})
	}
	result, err := store.Bootstrap(context.Background(), observerauth.BootstrapOptions{
		DisplayName:   name,
		Projects:      projects,
		Subscriptions: subscriptions,
	})
	if err != nil {
		t.Fatalf("Bootstrap(%s): %v", name, err)
	}
	return result.Consumer, result.Token
}

// newAPIConsumerWithTypes creates a consumer with per-project event types.
// Projects without an explicit type set use the default set.
func newAPIConsumerWithTypes(t *testing.T, store *observerauth.Store, name string,
	types map[uuid.UUID][]string, projects ...uuid.UUID) (observerauth.Consumer, string) {
	t.Helper()

	subscriptions := make([]observerauth.SubscriptionOptions, 0, len(projects))
	for _, project := range projects {
		eventTypes := types[project]
		if len(eventTypes) == 0 {
			eventTypes = observerauth.DefaultEventTypes
		}
		subscriptions = append(subscriptions, observerauth.SubscriptionOptions{
			ProjectID:  project,
			EventTypes: eventTypes,
		})
	}
	result, err := store.Bootstrap(context.Background(), observerauth.BootstrapOptions{
		DisplayName:   name,
		Projects:      projects,
		Subscriptions: subscriptions,
	})
	if err != nil {
		t.Fatalf("Bootstrap(%s): %v", name, err)
	}
	return result.Consumer, result.Token
}

type httpResult struct {
	Status int
	Body   []byte
}

func apiRequest(t *testing.T, server *httptest.Server, method, path, token, body string) httpResult {
	t.Helper()

	request, err := http.NewRequest(method, server.URL+path, strings.NewReader(body))
	if err != nil {
		t.Fatalf("new request %s %s: %v", method, path, err)
	}
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}
	if body != "" {
		request.Header.Set("Content-Type", "application/json")
	}
	client := &http.Client{Timeout: 10 * time.Second}
	response, err := client.Do(request)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	defer response.Body.Close()
	payload, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read %s %s: %v", method, path, err)
	}
	return httpResult{Status: response.StatusCode, Body: payload}
}

func decodeJSON(t *testing.T, result httpResult, dst any) {
	t.Helper()
	if err := json.Unmarshal(result.Body, dst); err != nil {
		t.Fatalf("decode %q: %v", result.Body, err)
	}
}

type eventPayload struct {
	EventID     string  `json:"event_id"`
	EventKey    string  `json:"event_key"`
	EventType   string  `json:"event_type"`
	ProjectID   string  `json:"project_id"`
	TaskID      string  `json:"task_id"`
	TaskTitle   string  `json:"task_title"`
	Status      string  `json:"status"`
	HeadCommit  *string `json:"head_commit"`
	ProjectName string  `json:"project_name"`
}

type deliveryPayload struct {
	DeliveryID     string       `json:"delivery_id"`
	DeliveryCursor string       `json:"delivery_cursor"`
	Status         string       `json:"status"`
	DeliveredAt    *string      `json:"delivered_at"`
	SupersededAt   *string      `json:"superseded_at"`
	Event          eventPayload `json:"event"`
}

type deliveryListPayload struct {
	Deliveries         []deliveryPayload `json:"deliveries"`
	NextDeliveryCursor *string           `json:"next_delivery_cursor"`
}

type snapshotItemPayload struct {
	EventID         string  `json:"event_id"`
	EventKey        string  `json:"event_key"`
	EventType       string  `json:"event_type"`
	ProjectID       string  `json:"project_id"`
	ProjectName     string  `json:"project_name"`
	TaskID          string  `json:"task_id"`
	TaskTitle       string  `json:"task_title"`
	Status          string  `json:"status"`
	ContentRevision *int64  `json:"content_revision,omitempty"`
	RunTaskRevision *int64  `json:"run_task_revision,omitempty"`
	ReviewedRunID   *string `json:"reviewed_run_id"`
	RunID           *string `json:"run_id"`
	HeadCommit      *string `json:"head_commit"`
	CreatedAt       string  `json:"created_at"`
}

type snapshotPayload struct {
	SnapshotVersion    int64                 `json:"snapshot_version"`
	NextSnapshotCursor *string               `json:"next_snapshot_cursor"`
	Tasks              []snapshotItemPayload `json:"tasks"`
}

// TestAPISnapshotCarriesContentRevision verifies the additive outward
// content_revision field: a snapshot materialized from a task whose content
// revision differs from its lifecycle revision exposes the content number,
// not the lifecycle one (FIND-002, observer OpenAPI).
func TestAPISnapshotCarriesContentRevision(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "snapshot-content", uuid.MustParse(fixtureProject))

	const taskID = "32000000-0000-4000-8000-000000000001"
	const runID = "42000000-0000-4000-8000-000000000001"
	base := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: fixtureProject, Status: "review",
		ReviewPolicy: "required", Revision: 9, ContentRevision: 4, UpdatedAt: base,
	})
	f.seedRunWithGit(t, runID, taskID, 1, 7, fixtureHeadA)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runID, Type: "task.reviewed",
		Data:      map[string]any{"status": "review", "revision": 9, "content_revision": 4},
		CreatedAt: base,
	})
	pollOnce(f, t)

	result := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
	if result.Status != http.StatusOK {
		t.Fatalf("GET tasks = %d: %s", result.Status, result.Body)
	}
	var page snapshotPayload
	decodeJSON(t, result, &page)
	if len(page.Tasks) != 1 || page.Tasks[0].TaskID != taskID {
		t.Fatalf("snapshot tasks = %+v, want only %s", page.Tasks, taskID)
	}
	item := page.Tasks[0]
	if item.ContentRevision == nil || *item.ContentRevision != 4 {
		t.Fatalf("snapshot content_revision = %v, want 4", item.ContentRevision)
	}
	if item.RunTaskRevision == nil || *item.RunTaskRevision != 7 {
		t.Fatalf("snapshot run_task_revision = %v, want 7", item.RunTaskRevision)
	}
}

func seedReviewState(f *observerFixture, t *testing.T, taskID, runID, projectID, head string,
	updatedAt time.Time) {
	t.Helper()
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: projectID, Status: "review", ReviewPolicy: "required",
		Revision: 8, UpdatedAt: updatedAt,
	})
	f.seedRunWithGit(t, runID, taskID, 1, 7, head)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID:    taskID,
		RunID:     runID,
		Type:      "task.reviewed",
		Data:      map[string]any{"status": "review", "revision": 8},
		CreatedAt: updatedAt,
	})
}

// seedProvenanceState seeds a non-review task with its provenance run and
// audit record (EVT-001b).
func seedProvenanceState(f *observerFixture, t *testing.T, taskID, runID, projectID,
	status, head string, updatedAt time.Time) {
	t.Helper()
	eventType := map[string]string{
		"failed":    "task.failed",
		"blocked":   "task.blocked",
		"cancelled": "task.cancelled",
		"done":      "task.done",
	}[status]
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: projectID, Status: status, UpdatedAt: updatedAt,
	})
	f.seedRunWithGit(t, runID, taskID, 1, 7, head)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID:    taskID,
		RunID:     runID,
		Type:      eventType,
		Data:      map[string]any{"status": status},
		CreatedAt: updatedAt,
	})
}

func pollOnce(f *observerFixture, t *testing.T) {
	t.Helper()
	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 50})
	if _, err := engine.Poll(context.Background()); err != nil {
		t.Fatalf("Poll(): %v", err)
	}
}

func deliveryRow(t *testing.T, h *testkit.Harness, deliveryID string) (string, int64, *time.Time) {
	t.Helper()
	var status string
	var cursor int64
	var deliveredAt *time.Time
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT status, delivery_cursor, delivered_at
		 FROM observer.observer_deliveries WHERE delivery_id = $1`, deliveryID).
		Scan(&status, &cursor, &deliveredAt); err != nil {
		t.Fatalf("read delivery %s: %v", deliveryID, err)
	}
	return status, cursor, deliveredAt
}

func journalCount(t *testing.T, h *testkit.Harness, deliveryID string) int {
	t.Helper()
	var count int
	if err := h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM observer.observer_delivery_mutations WHERE delivery_id = $1`,
		deliveryID).Scan(&count); err != nil {
		t.Fatalf("count mutations of %s: %v", deliveryID, err)
	}
	return count
}

func auditCount(t *testing.T, h *testkit.Harness) int {
	t.Helper()
	return h.CountRows("observer.observer_audit")
}

// TestAPIDeliveriesReadReceipt verifies API-014/STORE-004: issuing a delivery
// moves pending to delivered without a journal row and without a new cursor,
// and a repeated GET is idempotent per delivery.
func TestAPIDeliveriesReadReceipt(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	consumer, token := newAPIConsumer(t, store, "reader", uuid.MustParse(fixtureProject))

	const taskID = "10000000-0000-4000-8000-000000000001"
	const runID = "20000000-0000-4000-8000-000000000001"
	base := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA, base)
	pollOnce(f, t)

	var deliveryID string
	var initialCursor int64
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT delivery_id, delivery_cursor FROM observer.observer_deliveries
		 WHERE consumer_id = $1`, consumer.ID).Scan(&deliveryID, &initialCursor); err != nil {
		t.Fatalf("read the seeded delivery: %v", err)
	}
	beforeJournal := journalCount(t, f.h, deliveryID)

	first := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	if first.Status != http.StatusOK {
		t.Fatalf("GET deliveries = %d: %s", first.Status, first.Body)
	}
	var page deliveryListPayload
	decodeJSON(t, first, &page)
	if len(page.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(page.Deliveries))
	}
	if page.Deliveries[0].DeliveryID != deliveryID {
		t.Fatalf("delivery id = %q, want %q", page.Deliveries[0].DeliveryID, deliveryID)
	}
	if page.Deliveries[0].Status != "delivered" {
		t.Fatalf("status = %q, want delivered", page.Deliveries[0].Status)
	}
	if page.Deliveries[0].DeliveredAt == nil {
		t.Fatal("delivered_at is null after the read receipt")
	}
	if page.NextDeliveryCursor != nil {
		t.Fatalf("next_delivery_cursor = %v, want null", *page.NextDeliveryCursor)
	}
	if page.Deliveries[0].Event.EventID == "" || page.Deliveries[0].Event.EventKey == "" {
		t.Fatal("the nested event has no identity")
	}

	status, cursor, deliveredAt := deliveryRow(t, f.h, deliveryID)
	if status != "delivered" || deliveredAt == nil {
		t.Fatalf("stored status = %q, delivered_at = %v", status, deliveredAt)
	}
	if cursor != initialCursor {
		t.Fatalf("read receipt moved delivery_cursor: %d -> %d", initialCursor, cursor)
	}
	if got := journalCount(t, f.h, deliveryID); got != beforeJournal {
		t.Fatalf("read receipt added a journal row: %d -> %d", beforeJournal, got)
	}

	second := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	var repeated deliveryListPayload
	decodeJSON(t, second, &repeated)
	if len(repeated.Deliveries) != 1 || repeated.Deliveries[0].DeliveryID != deliveryID {
		t.Fatalf("repeated GET returned a different delivery set: %+v", repeated.Deliveries)
	}
	if got := f.h.CountRows("observer.observer_deliveries"); got != 1 {
		t.Fatalf("deliveries = %d, want 1", got)
	}
}

// TestAPIDeliveriesPagination verifies the keyset page and cursor separation
// (API-015, ACC-OBS-025, ACC-OBS-029).
func TestAPIDeliveriesPagination(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "pager", uuid.MustParse(fixtureProject))

	base := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	for i := 0; i < 3; i++ {
		taskID := uuid.NewString()
		runID := uuid.NewString()
		head := strings.Repeat("a", 39) + string(rune('0'+i))
		seedReviewState(f, t, taskID, runID, fixtureProject, head, base.Add(time.Duration(i)*time.Second))
	}
	pollOnce(f, t)

	first := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath+"?limit=2", token, "")
	var page deliveryListPayload
	decodeJSON(t, first, &page)
	if len(page.Deliveries) != 2 || page.NextDeliveryCursor == nil {
		t.Fatalf("first page = %d deliveries, next = %v", len(page.Deliveries), page.NextDeliveryCursor)
	}

	second := apiRequest(t, server, http.MethodGet,
		httpapi.DeliveriesPath+"?limit=2&after="+*page.NextDeliveryCursor, token, "")
	var next deliveryListPayload
	decodeJSON(t, second, &next)
	if len(next.Deliveries) != 1 || next.NextDeliveryCursor != nil {
		t.Fatalf("second page = %d deliveries, next = %v", len(next.Deliveries), next.NextDeliveryCursor)
	}
	seen := map[string]bool{}
	for _, delivery := range append(page.Deliveries, next.Deliveries...) {
		if seen[delivery.DeliveryID] {
			t.Fatalf("delivery %s was returned twice", delivery.DeliveryID)
		}
		seen[delivery.DeliveryID] = true
	}
	if len(seen) != 3 {
		t.Fatalf("paged deliveries = %d, want 3", len(seen))
	}

	// A syntactically valid cursor with a sequence that no longer exists is a
	// valid lower bound (API-015).
	empty := apiRequest(t, server, http.MethodGet,
		httpapi.DeliveriesPath+"?after=dlv1_"+encodeSeq(t, 999999), token, "")
	var emptyPage deliveryListPayload
	decodeJSON(t, empty, &emptyPage)
	if empty.Status != http.StatusOK || len(emptyPage.Deliveries) != 0 {
		t.Fatalf("unknown sequence = %d, deliveries = %d", empty.Status, len(emptyPage.Deliveries))
	}

	// A cursor of another type is invalid_request.
	wrongType := apiRequest(t, server, http.MethodGet,
		httpapi.DeliveriesPath+"?after=evt1_"+encodeSeq(t, 1), token, "")
	if wrongType.Status != http.StatusBadRequest ||
		!strings.Contains(string(wrongType.Body), `"code":"invalid_request"`) {
		t.Fatalf("wrong cursor type = %d: %s", wrongType.Status, wrongType.Body)
	}
}

// encodeSeq builds the base64url JSON sequence payload used by tests to build
// a syntactically valid unknown sequence.
func encodeSeq(t *testing.T, seq int64) string {
	t.Helper()
	raw, err := json.Marshal(map[string]int64{"seq": seq})
	if err != nil {
		t.Fatalf("encode seq: %v", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw)
}

// tamperSnapshotVersion decodes a valid snapshot cursor, rewrites its version
// and re-encodes it. The result is well formed but points to an unknown
// version.
func tamperSnapshotVersion(t *testing.T, cursor string, delta int64) string {
	t.Helper()
	const prefix = "snp1_"
	if !strings.HasPrefix(cursor, prefix) {
		t.Fatalf("cursor %q has no %s prefix", cursor, prefix)
	}
	raw, err := base64.RawURLEncoding.DecodeString(cursor[len(prefix):])
	if err != nil {
		t.Fatalf("decode cursor: %v", err)
	}
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil {
		t.Fatalf("decode cursor JSON: %v", err)
	}
	version, ok := payload["v"].(float64)
	if !ok {
		t.Fatalf("cursor payload has no version: %v", payload)
	}
	payload["v"] = int64(version) + delta
	raw, err = json.Marshal(payload)
	if err != nil {
		t.Fatalf("encode cursor JSON: %v", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(raw)
}

// TestAPIAckIdempotency verifies idempotent ack, replay before state checks,
// the journal row and the idempotency conflict (ACC-OBS-014, ACC-OBS-029).
func TestAPIAckIdempotency(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "acker", uuid.MustParse(fixtureProject))

	const taskID = "10000000-0000-4000-8000-000000000002"
	const runID = "20000000-0000-4000-8000-000000000002"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadB,
		time.Date(2026, 12, 8, 11, 0, 0, 0, time.UTC))
	pollOnce(f, t)

	page := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	var list deliveryListPayload
	decodeJSON(t, page, &list)
	if len(list.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(list.Deliveries))
	}
	deliveryID := list.Deliveries[0].DeliveryID
	_, cursorBefore, _ := deliveryRow(t, f.h, deliveryID)
	journalBefore := journalCount(t, f.h, deliveryID)

	ackPath := httpapi.DeliveriesPath + "/" + deliveryID + "/ack"
	first := apiRequest(t, server, http.MethodPost, ackPath, token, `{"request_key":"ack-1"}`)
	if first.Status != http.StatusOK {
		t.Fatalf("ack = %d: %s", first.Status, first.Body)
	}
	status, cursorAfter, _ := deliveryRow(t, f.h, deliveryID)
	if status != "acked" {
		t.Fatalf("status = %q, want acked", status)
	}
	if cursorAfter <= cursorBefore {
		t.Fatalf("ack did not advance delivery_cursor: %d -> %d", cursorBefore, cursorAfter)
	}
	if journalCount(t, f.h, deliveryID) != journalBefore+1 {
		t.Fatal("ack did not append exactly one journal row")
	}
	auditAfterFirst := auditCount(t, f.h)

	replay := apiRequest(t, server, http.MethodPost, ackPath, token, `{"request_key":"ack-1"}`)
	if replay.Status != http.StatusOK || string(replay.Body) != string(first.Body) {
		t.Fatalf("replay = %d %s, want the stored %s", replay.Status, replay.Body, first.Body)
	}
	if journalCount(t, f.h, deliveryID) != journalBefore+1 {
		t.Fatal("idempotent replay created a second journal row")
	}
	if auditCount(t, f.h) != auditAfterFirst {
		t.Fatal("idempotent replay wrote a second audit row")
	}
	if _, cursorReplay, _ := deliveryRow(t, f.h, deliveryID); cursorReplay != cursorAfter {
		t.Fatal("idempotent replay moved delivery_cursor")
	}

	// Same key, another delivery is an idempotency conflict.
	otherTask := "10000000-0000-4000-8000-000000000003"
	otherRun := "20000000-0000-4000-8000-000000000003"
	seedReviewState(f, t, otherTask, otherRun, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	all := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	var after deliveryListPayload
	decodeJSON(t, all, &after)
	var otherID string
	for _, delivery := range after.Deliveries {
		if delivery.DeliveryID != deliveryID {
			otherID = delivery.DeliveryID
		}
	}
	if otherID == "" {
		t.Fatal("the second delivery is missing")
	}
	conflict := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+otherID+"/ack", token, `{"request_key":"ack-1"}`)
	if conflict.Status != http.StatusConflict ||
		!strings.Contains(string(conflict.Body), `"code":"idempotency_conflict"`) {
		t.Fatalf("conflict = %d: %s", conflict.Status, conflict.Body)
	}

	// A fresh key on an already acked delivery returns acked without a
	// second mutation.
	repeat := apiRequest(t, server, http.MethodPost, ackPath, token, `{"request_key":"ack-2"}`)
	if repeat.Status != http.StatusOK ||
		!strings.Contains(string(repeat.Body), `"status":"acked"`) {
		t.Fatalf("repeat ack = %d: %s", repeat.Status, repeat.Body)
	}
	if journalCount(t, f.h, deliveryID) != journalBefore+1 {
		t.Fatal("a repeat ack of an acked delivery created a journal row")
	}
}

// TestAPIAckStateErrors verifies expired and superseded deliveries and the
// ownership rules (API-017, OBSSEC-003).
func TestAPIAckStateErrors(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "owner", uuid.MustParse(fixtureProject))
	_, otherToken := newAPIConsumer(t, store, "stranger", uuid.MustParse(fixtureProject))

	const taskID = "10000000-0000-4000-8000-000000000004"
	const runID = "20000000-0000-4000-8000-000000000004"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 8, 13, 0, 0, 0, time.UTC))
	pollOnce(f, t)

	page := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	var list deliveryListPayload
	decodeJSON(t, page, &list)
	if len(list.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(list.Deliveries))
	}
	deliveryID := list.Deliveries[0].DeliveryID

	foreign := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+deliveryID+"/ack", otherToken, `{"request_key":"k-foreign"}`)
	if foreign.Status != http.StatusForbidden {
		t.Fatalf("foreign ack = %d: %s", foreign.Status, foreign.Body)
	}
	missing := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/dlv_missing/ack", token, `{"request_key":"k-missing"}`)
	if missing.Status != http.StatusNotFound {
		t.Fatalf("missing delivery ack = %d: %s", missing.Status, missing.Body)
	}

	// A superseded delivery may be acked for inbox cleanup.
	f.h.Exec(`UPDATE observer.observer_deliveries
		SET superseded_at = now(), superseded_reason = 'state_changed'
		WHERE delivery_id = $1`, deliveryID)
	superseded := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+deliveryID+"/ack", token, `{"request_key":"k-superseded"}`)
	if superseded.Status != http.StatusOK {
		t.Fatalf("superseded ack = %d: %s", superseded.Status, superseded.Body)
	}

	// An expired delivery is invalid_request with details.reason.
	f.h.Exec(`UPDATE observer.observer_deliveries
		SET status = 'expired', acked_at = NULL WHERE delivery_id = $1`, deliveryID)
	expired := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+deliveryID+"/ack", token, `{"request_key":"k-expired"}`)
	if expired.Status != http.StatusBadRequest {
		t.Fatalf("expired ack = %d: %s", expired.Status, expired.Body)
	}
	var envelope struct {
		Code    string         `json:"code"`
		Details map[string]any `json:"details"`
	}
	decodeJSON(t, expired, &envelope)
	if envelope.Code != "invalid_request" || envelope.Details["reason"] != "expired" {
		t.Fatalf("expired envelope = %+v", envelope)
	}
}

// TestAPISnapshotVersioningAndBindings verifies the versioned snapshot, the
// filter binding and the consumer binding (API-012/API-013, ACC-OBS-028).
func TestAPISnapshotVersioningAndBindings(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "snapshotter", uuid.MustParse(fixtureProject))
	_, otherToken := newAPIConsumer(t, store, "snapshotter2", uuid.MustParse(fixtureProject))

	base := time.Date(2026, 12, 8, 14, 0, 0, 0, time.UTC)
	taskA1 := "30000000-0000-4000-8000-000000000001"
	taskA2 := "30000000-0000-4000-8000-000000000002"
	taskB := "30000000-0000-4000-8000-000000000003"
	taskRunning := "30000000-0000-4000-8000-000000000004"
	seedReviewState(f, t, taskA1, "40000000-0000-4000-8000-000000000001", fixtureProject, fixtureHeadA, base)
	seedReviewState(f, t, taskA2, "40000000-0000-4000-8000-000000000002", fixtureProject, fixtureHeadB, base.Add(time.Second))
	seedReviewState(f, t, taskB, "40000000-0000-4000-8000-000000000003", fixtureSecondProject, fixtureHeadA, base.Add(2*time.Second))
	// A non-actionable status never appears in a snapshot response.
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskRunning, ProjectID: fixtureProject, Status: "running",
		UpdatedAt: base.Add(3 * time.Second),
	})
	pollOnce(f, t)

	first := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?limit=1", token, "")
	if first.Status != http.StatusOK {
		t.Fatalf("GET tasks = %d: %s", first.Status, first.Body)
	}
	var page snapshotPayload
	decodeJSON(t, first, &page)
	if page.SnapshotVersion <= 0 {
		t.Fatalf("snapshot_version = %d", page.SnapshotVersion)
	}
	if len(page.Tasks) != 1 || page.NextSnapshotCursor == nil {
		t.Fatalf("first page = %d tasks, next = %v", len(page.Tasks), page.NextSnapshotCursor)
	}
	for _, task := range page.Tasks {
		if task.ProjectID != fixtureProject {
			t.Fatalf("foreign project %s leaked into the snapshot", task.ProjectID)
		}
		if task.EventKey == "" || task.EventID == "" || task.ProjectName == "" {
			t.Fatalf("snapshot item lacks event metadata: %+v", task)
		}
	}

	second := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?limit=1&snapshot_cursor="+*page.NextSnapshotCursor, token, "")
	var secondPage snapshotPayload
	decodeJSON(t, second, &secondPage)
	if secondPage.SnapshotVersion != page.SnapshotVersion {
		t.Fatalf("second page changed the version: %d != %d",
			secondPage.SnapshotVersion, page.SnapshotVersion)
	}
	if len(secondPage.Tasks) != 1 || secondPage.NextSnapshotCursor != nil {
		t.Fatalf("second page = %d tasks, next = %v",
			len(secondPage.Tasks), secondPage.NextSnapshotCursor)
	}
	seen := map[string]bool{}
	for _, task := range append(page.Tasks, secondPage.Tasks...) {
		if task.TaskID == taskB {
			t.Fatal("a task of a project outside the allowlist was returned")
		}
		if task.TaskID == taskRunning {
			t.Fatal("a non-actionable task status was returned")
		}
		seen[task.TaskID] = true
	}
	if len(seen) != 2 {
		t.Fatalf("paged tasks = %d, want 2", len(seen))
	}

	// A changing filter binding is invalid_request.
	changedLimit := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?limit=2&snapshot_cursor="+*page.NextSnapshotCursor, token, "")
	if changedLimit.Status != http.StatusBadRequest {
		t.Fatalf("changed limit = %d: %s", changedLimit.Status, changedLimit.Body)
	}
	changedStatus := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?limit=1&status=failed&snapshot_cursor="+*page.NextSnapshotCursor, token, "")
	if changedStatus.Status != http.StatusBadRequest {
		t.Fatalf("changed status = %d: %s", changedStatus.Status, changedStatus.Body)
	}
	// A cursor of another consumer is invalid_request even with the same
	// filter.
	foreignCursor := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?limit=1&snapshot_cursor="+*page.NextSnapshotCursor, otherToken, "")
	if foreignCursor.Status != http.StatusBadRequest {
		t.Fatalf("foreign cursor = %d: %s", foreignCursor.Status, foreignCursor.Body)
	}
	// An unknown or expired version is invalid_request.
	forged := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?limit=1&snapshot_cursor="+tamperSnapshotVersion(t, *page.NextSnapshotCursor, 1000), token, "")
	if forged.Status != http.StatusBadRequest {
		t.Fatalf("unknown version = %d: %s", forged.Status, forged.Body)
	}
	// A project outside the allowlist is forbidden.
	forbiddenProject := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?project_id="+fixtureSecondProject, token, "")
	if forbiddenProject.Status != http.StatusForbidden {
		t.Fatalf("foreign project filter = %d: %s", forbiddenProject.Status, forbiddenProject.Body)
	}
}

// TestAPINoDuplicatesAndSecrets verifies deduplication across repeated polls,
// ACC-OBS-016, and that responses and logs never contain the raw token
// (ACC-OBS-004, ACC-OBS-013).
func TestAPINoDuplicatesAndSecrets(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	f := newObserverFixture(t)
	server, store := startAPI(t, f, logger)
	_, token := newAPIConsumer(t, store, "dedup", uuid.MustParse(fixtureProject))

	const taskID = "50000000-0000-4000-8000-000000000001"
	const runID = "60000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 8, 15, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	pollOnce(f, t)

	if got := f.h.CountRows("observer.observer_deliveries"); got != 1 {
		t.Fatalf("repeated poll created %d deliveries, want 1", got)
	}
	page := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	var list deliveryListPayload
	decodeJSON(t, page, &list)
	if len(list.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(list.Deliveries))
	}
	if list.Deliveries[0].Event.EventKey == "" {
		t.Fatal("the delivery event has no event_key")
	}

	ackPath := httpapi.DeliveriesPath + "/" + list.Deliveries[0].DeliveryID + "/ack"
	ack := apiRequest(t, server, http.MethodPost, ackPath, token,
		`{"request_key":"`+token+`"}`)
	if ack.Status != http.StatusOK {
		t.Fatalf("ack = %d: %s", ack.Status, ack.Body)
	}

	for _, payload := range [][]byte{page.Body, ack.Body} {
		if bytes.Contains(payload, []byte(token)) {
			t.Fatal("a response body contains the raw bearer token")
		}
	}
	if strings.Contains(logs.String(), token) {
		t.Fatal("the structured log contains the raw bearer token")
	}
}

// TestAPINoSubscriptionNoDelivery verifies ACC-OBS-018 on the server side: an
// allowlisted consumer without a subscription receives no delivery.
func TestAPINoSubscriptionNoDelivery(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)

	result, err := store.Bootstrap(context.Background(), observerauth.BootstrapOptions{
		DisplayName: "unsubscribed",
		Projects:    []uuid.UUID{uuid.MustParse(fixtureProject)},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	const taskID = "50000000-0000-4000-8000-000000000002"
	const runID = "60000000-0000-4000-8000-000000000002"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadB,
		time.Date(2026, 12, 8, 16, 0, 0, 0, time.UTC))
	pollOnce(f, t)

	if got := f.h.CountRows("observer.observer_events"); got != 1 {
		t.Fatalf("events = %d, want 1", got)
	}
	page := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, result.Token, "")
	var list deliveryListPayload
	decodeJSON(t, page, &list)
	if len(list.Deliveries) != 0 {
		t.Fatalf("an unsubscribed consumer received %d deliveries", len(list.Deliveries))
	}
}

// base64RawURL is a helper shared by the tests that build a cursor payload.
func base64RawURL(raw []byte) string {
	return base64.RawURLEncoding.EncodeToString(raw)
}

// TestAPISnapshotCanonicalMetadataWithoutEvent verifies that a snapshot row
// without a materialized observer event still gets the canonical event
// identity, the project name from the project view, and that the identity is
// identical to the event reconcile creates afterwards (parity).
func TestAPISnapshotCanonicalMetadataWithoutEvent(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "snapshot-parity", uuid.MustParse(fixtureProject))

	const taskID = "70000000-0000-4000-8000-000000000001"
	const runID = "71000000-0000-4000-8000-000000000001"
	base := time.Date(2026, 12, 8, 17, 0, 0, 0, time.UTC)
	// No poll yet: observer_events has no event for this task.
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA, base)

	before := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
	if before.Status != http.StatusOK {
		t.Fatalf("GET tasks before poll = %d: %s", before.Status, before.Body)
	}
	var snapshot snapshotPayload
	decodeJSON(t, before, &snapshot)
	if len(snapshot.Tasks) != 1 {
		t.Fatalf("tasks before poll = %d, want 1", len(snapshot.Tasks))
	}
	row := snapshot.Tasks[0]
	if row.EventID == "" || row.EventKey == "" || row.EventType == "" {
		t.Fatalf("derived event identity is empty: %+v", row)
	}
	if row.EventType != "review_ready" {
		t.Fatalf("event_type = %q, want review_ready", row.EventType)
	}
	if row.ProjectName != "alpha" {
		t.Fatalf("project_name = %q, want alpha", row.ProjectName)
	}
	if row.ReviewedRunID == nil || *row.ReviewedRunID != runID {
		t.Fatalf("reviewed_run_id = %v, want %s", row.ReviewedRunID, runID)
	}

	// Materialize the event through the normal reconcile path and compare the
	// identities. snapshot and audit must produce one event_key/event_id.
	pollOnce(f, t)

	var storedKey, storedID string
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT event_key, event_id::text FROM observer.observer_events WHERE task_id = $1`,
		taskID).Scan(&storedKey, &storedID); err != nil {
		t.Fatalf("read the materialized event: %v", err)
	}
	if storedKey != row.EventKey || storedID != row.EventID {
		t.Fatalf("parity mismatch: snapshot %s/%s, reconcile %s/%s",
			row.EventKey, row.EventID, storedKey, storedID)
	}

	after := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
	var again snapshotPayload
	decodeJSON(t, after, &again)
	if len(again.Tasks) != 1 {
		t.Fatalf("tasks after poll = %d, want 1", len(again.Tasks))
	}
	if again.Tasks[0].EventKey != row.EventKey || again.Tasks[0].EventID != row.EventID {
		t.Fatalf("snapshot identity changed after poll: %+v -> %+v", row, again.Tasks[0])
	}
	if again.Tasks[0].ProjectName != "alpha" {
		t.Fatalf("project_name after poll = %q", again.Tasks[0].ProjectName)
	}
}

// TestAPISnapshotDoneWithoutEvent verifies that a "done" task appears only
// when a real done event exists (an enabled done subscription), and that its
// snapshot identity matches the event (EVT-002/EVT-008).
func TestAPISnapshotDoneWithoutEvent(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "snapshot-done", uuid.MustParse(fixtureProject))

	const taskID = "72000000-0000-4000-8000-000000000001"
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: fixtureProject, Status: "done",
		UpdatedAt: time.Date(2026, 12, 8, 18, 0, 0, 0, time.UTC),
	})
	pollOnce(f, t)

	if got := f.h.CountRows("observer.observer_events"); got != 0 {
		t.Fatalf("events = %d, want 0 (done is disabled by default)", got)
	}

	// Without a done subscription there is no done event, so the row is
	// omitted: its identity would never arrive as a delivery.
	disabled := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?status=done", token, "")
	if disabled.Status != http.StatusOK {
		t.Fatalf("GET tasks?status=done = %d: %s", disabled.Status, disabled.Body)
	}
	var empty snapshotPayload
	decodeJSON(t, disabled, &empty)
	if len(empty.Tasks) != 0 {
		t.Fatalf("done tasks without a subscription = %d, want 0", len(empty.Tasks))
	}

	// Enable done explicitly and materialize the event.
	_, doneToken := newAPIConsumerWithTypes(t, store, "snapshot-done-on",
		map[uuid.UUID][]string{uuid.MustParse(fixtureProject): {"done"}},
		uuid.MustParse(fixtureProject))
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, Type: "task.completed",
		Data:      map[string]any{"status": "done"},
		CreatedAt: time.Date(2026, 12, 8, 18, 0, 1, 0, time.UTC),
	})
	pollOnce(f, t)

	var storedKey, storedID string
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT event_key, event_id::text FROM observer.observer_events WHERE task_id = $1`,
		taskID).Scan(&storedKey, &storedID); err != nil {
		t.Fatalf("read the done event: %v", err)
	}

	page := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?status=done", doneToken, "")
	if page.Status != http.StatusOK {
		t.Fatalf("GET tasks?status=done = %d: %s", page.Status, page.Body)
	}
	var snapshot snapshotPayload
	decodeJSON(t, page, &snapshot)
	if len(snapshot.Tasks) != 1 {
		t.Fatalf("done tasks = %d, want 1", len(snapshot.Tasks))
	}
	row := snapshot.Tasks[0]
	if row.EventID != storedID || row.EventKey != storedKey {
		t.Fatalf("done row %s/%s does not match the event %s/%s",
			row.EventKey, row.EventID, storedKey, storedID)
	}
	if row.EventType != "done" {
		t.Fatalf("event_type = %q, want done", row.EventType)
	}
	if row.ProjectName != "alpha" {
		t.Fatalf("project_name = %q, want alpha", row.ProjectName)
	}
	if row.ReviewedRunID != nil {
		t.Fatalf("reviewed_run_id = %v, want null for a done task", *row.ReviewedRunID)
	}
}

// TestAPISnapshotPaginationSkipsRowsWithoutEvent verifies that rows without a
// canonical event are skipped without breaking limit or the next cursor.
func TestAPISnapshotPaginationSkipsRowsWithoutEvent(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "snapshot-pager", uuid.MustParse(fixtureProject))

	base := time.Date(2026, 12, 8, 19, 0, 0, 0, time.UTC)
	taskReview := "73000000-0000-4000-8000-000000000001"
	taskSkip := "73000000-0000-4000-8000-000000000002"
	taskFailed := "73000000-0000-4000-8000-000000000003"
	seedReviewState(f, t, taskReview, "74000000-0000-4000-8000-000000000001",
		fixtureProject, fixtureHeadA, base)
	// review without an succeeded run has no canonical event and is skipped.
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskSkip, ProjectID: fixtureProject, Status: "review",
		UpdatedAt: base.Add(time.Second),
	})
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskFailed, ProjectID: fixtureProject, Status: "failed",
		UpdatedAt: base.Add(2 * time.Second),
	})
	pollOnce(f, t)

	first := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?limit=1", token, "")
	var page snapshotPayload
	decodeJSON(t, first, &page)
	if first.Status != http.StatusOK || len(page.Tasks) != 1 {
		t.Fatalf("first page = %d, %d tasks: %s", first.Status, len(page.Tasks), first.Body)
	}
	if page.Tasks[0].TaskID != taskReview || page.NextSnapshotCursor == nil {
		t.Fatalf("first page row = %+v, next = %v", page.Tasks[0], page.NextSnapshotCursor)
	}

	second := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?limit=1&snapshot_cursor="+*page.NextSnapshotCursor, token, "")
	var secondPage snapshotPayload
	decodeJSON(t, second, &secondPage)
	if len(secondPage.Tasks) != 1 || secondPage.NextSnapshotCursor != nil {
		t.Fatalf("second page = %d tasks, next = %v", len(secondPage.Tasks), secondPage.NextSnapshotCursor)
	}
	if secondPage.Tasks[0].TaskID != taskFailed {
		t.Fatalf("second page row = %+v, want %s", secondPage.Tasks[0], taskFailed)
	}
	for _, row := range append(page.Tasks, secondPage.Tasks...) {
		if row.TaskID == taskSkip {
			t.Fatal("a row without a canonical event was returned")
		}
		if row.ProjectName != "alpha" {
			t.Fatalf("project_name = %q, want alpha", row.ProjectName)
		}
	}
}

// TestAPISnapshotParityAllStatuses verifies that a version materialized before
// the poll carries the same event identity that reconcile writes afterwards
// for review and for every provenance status (EVT-001b).
func TestAPISnapshotParityAllStatuses(t *testing.T) {
	cases := []struct {
		status string
		seed   func(*observerFixture, *testing.T, string, string, string, string, time.Time)
	}{
		{"review", func(f *observerFixture, t *testing.T, taskID, runID, projectID, head string, at time.Time) {
			seedReviewState(f, t, taskID, runID, projectID, head, at)
		}},
		{"failed", func(f *observerFixture, t *testing.T, taskID, runID, projectID, head string, at time.Time) {
			seedProvenanceState(f, t, taskID, runID, projectID, "failed", head, at)
		}},
		{"blocked", func(f *observerFixture, t *testing.T, taskID, runID, projectID, head string, at time.Time) {
			seedProvenanceState(f, t, taskID, runID, projectID, "blocked", head, at)
		}},
		{"cancelled", func(f *observerFixture, t *testing.T, taskID, runID, projectID, head string, at time.Time) {
			seedProvenanceState(f, t, taskID, runID, projectID, "cancelled", head, at)
		}},
	}

	for _, tc := range cases {
		t.Run(tc.status, func(t *testing.T) {
			f := newObserverFixture(t)
			server, store := startAPI(t, f, nil)
			_, token := newAPIConsumer(t, store, "parity-"+tc.status, uuid.MustParse(fixtureProject))

			taskID := uuid.NewString()
			runID := uuid.NewString()
			tc.seed(f, t, taskID, runID, fixtureProject, fixtureHeadA,
				time.Date(2026, 12, 8, 20, 0, 0, 0, time.UTC))

			before := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
			if before.Status != http.StatusOK {
				t.Fatalf("GET tasks before poll = %d: %s", before.Status, before.Body)
			}
			var snapshot snapshotPayload
			decodeJSON(t, before, &snapshot)
			if len(snapshot.Tasks) != 1 {
				t.Fatalf("tasks before poll = %d, want 1", len(snapshot.Tasks))
			}
			row := snapshot.Tasks[0]
			if row.EventID == "" || row.EventKey == "" || row.ProjectName != "alpha" {
				t.Fatalf("row metadata = %+v", row)
			}

			pollOnce(f, t)

			var storedKey, storedID string
			if err := f.h.Pool.QueryRow(context.Background(),
				`SELECT event_key, event_id::text FROM observer.observer_events WHERE task_id = $1`,
				taskID).Scan(&storedKey, &storedID); err != nil {
				t.Fatalf("read the materialized event: %v", err)
			}
			if storedKey != row.EventKey || storedID != row.EventID {
				t.Fatalf("parity mismatch: snapshot %s/%s, reconcile %s/%s",
					row.EventKey, row.EventID, storedKey, storedID)
			}
		})
	}
}

// TestAPISnapshotVersionMetadataIsStable verifies that a version stores its
// metadata once: a poll that materializes a new event does not change the
// payload of an existing version (API-013, STORE-022).
func TestAPISnapshotVersionMetadataIsStable(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const consumerID = "cns_stable"
	const taskID = "75000000-0000-4000-8000-000000000001"
	const runID = "76000000-0000-4000-8000-000000000001"
	f.h.SeedConsumer(testkit.ConsumerSeed{
		ID: consumerID, ProjectAllowlist: []string{fixtureProject},
	})
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 8, 21, 0, 0, 0, time.UTC))

	apiStore := obspostgres.NewAPI(f.h.Pool, "public")
	materializer := snapshots.New(f.h.Pool, snapshots.Options{
		Schema: "public",
		TTL:    time.Hour,
		Enrich: apiStore.Enrich,
	})
	filter := snapshots.Filter{
		Statuses: []string{"review", "failed", "blocked", "cancelled", "done"},
		Limit:    50,
	}
	filterKey, err := filter.Key()
	if err != nil {
		t.Fatalf("filter key: %v", err)
	}
	version, err := materializer.Create(ctx, consumerID, filter)
	if err != nil {
		t.Fatalf("Create(): %v", err)
	}

	first, _, err := materializer.Page(ctx, consumerID, version.SnapshotVersion, filterKey, nil, 10)
	if err != nil {
		t.Fatalf("Page() before poll: %v", err)
	}
	if len(first) != 1 {
		t.Fatalf("items before poll = %d, want 1", len(first))
	}
	before := append([]byte(nil), first[0].Payload...)

	var beforePayload snapshotItemPayload
	if err := json.Unmarshal(before, &beforePayload); err != nil {
		t.Fatalf("decode payload: %v", err)
	}
	if beforePayload.EventKey == "" || beforePayload.EventID == "" || beforePayload.CreatedAt == "" {
		t.Fatalf("payload lacks canonical metadata: %s", before)
	}

	// Materialize the event through the normal poll.
	pollOnce(f, t)
	if got := f.h.CountRows("observer.observer_events"); got != 1 {
		t.Fatalf("events after poll = %d, want 1", got)
	}

	second, _, err := materializer.Page(ctx, consumerID, version.SnapshotVersion, filterKey, nil, 10)
	if err != nil {
		t.Fatalf("Page() after poll: %v", err)
	}
	if len(second) != 1 {
		t.Fatalf("items after poll = %d, want 1", len(second))
	}
	if !bytes.Equal(before, second[0].Payload) {
		t.Fatalf("version payload changed after poll:\nbefore: %s\nafter:  %s",
			before, second[0].Payload)
	}
}

// TestAPISnapshotSkipsInvalidState verifies H3: a task with an invalid
// head_commit is skipped instead of failing the whole version.
func TestAPISnapshotSkipsInvalidState(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "snapshot-invalid", uuid.MustParse(fixtureProject))

	const taskID = "77000000-0000-4000-8000-000000000001"
	const runID = "78000000-0000-4000-8000-000000000001"
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required",
		UpdatedAt: time.Date(2026, 12, 8, 22, 0, 0, 0, time.UTC),
	})
	f.seedRunWithGit(t, runID, taskID, 1, 7, "not-a-40-hex-sha")

	page := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
	if page.Status != http.StatusOK {
		t.Fatalf("GET tasks with an invalid state = %d: %s", page.Status, page.Body)
	}
	var snapshot snapshotPayload
	decodeJSON(t, page, &snapshot)
	if snapshot.SnapshotVersion <= 0 {
		t.Fatal("the version was not created")
	}
	if len(snapshot.Tasks) != 0 {
		t.Fatalf("invalid state tasks = %d, want 0", len(snapshot.Tasks))
	}
}

// TestAPIProjectAllowlistIsolation verifies ACC-OBS-001: two consumers with
// different project allowlists see only their own tasks and deliveries and
// cannot ack a foreign delivery.
func TestAPIProjectAllowlistIsolation(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	alpha := uuid.MustParse(fixtureProject)
	beta := uuid.MustParse(fixtureSecondProject)
	_, alphaToken := newAPIConsumer(t, store, "alpha-reader", alpha)
	_, betaToken := newAPIConsumer(t, store, "beta-reader", beta)

	base := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	alphaTask := "80000000-0000-4000-8000-000000000001"
	betaTask := "80000000-0000-4000-8000-000000000002"
	seedReviewState(f, t, alphaTask, "81000000-0000-4000-8000-000000000001",
		fixtureProject, fixtureHeadA, base)
	seedReviewState(f, t, betaTask, "81000000-0000-4000-8000-000000000002",
		fixtureSecondProject, fixtureHeadB, base.Add(time.Second))
	pollOnce(f, t)

	alphaTasks := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, alphaToken, "")
	if alphaTasks.Status != http.StatusOK {
		t.Fatalf("alpha GET tasks = %d: %s", alphaTasks.Status, alphaTasks.Body)
	}
	var alphaSnapshot snapshotPayload
	decodeJSON(t, alphaTasks, &alphaSnapshot)
	if len(alphaSnapshot.Tasks) != 1 || alphaSnapshot.Tasks[0].TaskID != alphaTask {
		t.Fatalf("alpha tasks = %+v, want only %s", alphaSnapshot.Tasks, alphaTask)
	}

	betaTasks := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, betaToken, "")
	var betaSnapshot snapshotPayload
	decodeJSON(t, betaTasks, &betaSnapshot)
	if len(betaSnapshot.Tasks) != 1 || betaSnapshot.Tasks[0].TaskID != betaTask {
		t.Fatalf("beta tasks = %+v, want only %s", betaSnapshot.Tasks, betaTask)
	}

	forbiddenProject := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?project_id="+fixtureSecondProject, alphaToken, "")
	if forbiddenProject.Status != http.StatusForbidden {
		t.Fatalf("alpha filter on beta = %d: %s", forbiddenProject.Status, forbiddenProject.Body)
	}

	alphaDeliveries := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, alphaToken, "")
	var alphaList deliveryListPayload
	decodeJSON(t, alphaDeliveries, &alphaList)
	if len(alphaList.Deliveries) != 1 || alphaList.Deliveries[0].Event.TaskID != alphaTask {
		t.Fatalf("alpha deliveries = %+v", alphaList.Deliveries)
	}
	betaDeliveries := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, betaToken, "")
	var betaList deliveryListPayload
	decodeJSON(t, betaDeliveries, &betaList)
	if len(betaList.Deliveries) != 1 || betaList.Deliveries[0].Event.TaskID != betaTask {
		t.Fatalf("beta deliveries = %+v", betaList.Deliveries)
	}

	foreignAck := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+betaList.Deliveries[0].DeliveryID+"/ack",
		alphaToken, `{"request_key":"cross-project"}`)
	if foreignAck.Status != http.StatusForbidden {
		t.Fatalf("alpha ack of beta delivery = %d: %s", foreignAck.Status, foreignAck.Body)
	}
}

// ackPost performs one ack request without using testing.T from a goroutine.
func ackPost(server *httptest.Server, deliveryID, token, requestKey string) (int, []byte, error) {
	request, err := http.NewRequest(http.MethodPost,
		server.URL+httpapi.DeliveriesPath+"/"+deliveryID+"/ack",
		strings.NewReader(`{"request_key":"`+requestKey+`"}`))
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
	body, err := io.ReadAll(response.Body)
	return response.StatusCode, body, err
}

// TestAPIAckRace verifies that two concurrent acks of one delivery produce
// exactly one ack mutation.
func TestAPIAckRace(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "ack-racer", uuid.MustParse(fixtureProject))

	seedReviewState(f, t, "82000000-0000-4000-8000-000000000001",
		"83000000-0000-4000-8000-000000000001", fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 9, 11, 0, 0, 0, time.UTC))
	pollOnce(f, t)

	page := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	var list deliveryListPayload
	decodeJSON(t, page, &list)
	if len(list.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(list.Deliveries))
	}
	deliveryID := list.Deliveries[0].DeliveryID
	journalBefore := journalCount(t, f.h, deliveryID)

	type result struct {
		status int
		body   []byte
		err    error
	}
	results := make(chan result, 2)
	start := make(chan struct{})
	var wait sync.WaitGroup
	for _, key := range []string{"race-1", "race-2"} {
		wait.Add(1)
		go func(key string) {
			defer wait.Done()
			<-start
			status, body, err := ackPost(server, deliveryID, token, key)
			results <- result{status: status, body: body, err: err}
		}(key)
	}
	close(start)
	wait.Wait()
	close(results)

	okCount := 0
	for result := range results {
		if result.err != nil {
			t.Fatalf("ack request: %v", result.err)
		}
		// Both keys are distinct, so the loser waits on the row lock, re-reads
		// the already acked row and returns the current acked state (200).
		if result.status != http.StatusOK {
			t.Fatalf("ack race status = %d: %s", result.status, result.body)
		}
		okCount++
	}
	if okCount != 2 {
		t.Fatalf("successful acks = %d, want 2", okCount)
	}

	var ackMutations int
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT count(*) FROM observer.observer_delivery_mutations
		 WHERE delivery_id = $1 AND mutation = 'ack'`, deliveryID).Scan(&ackMutations); err != nil {
		t.Fatalf("count ack mutations: %v", err)
	}
	if ackMutations != 1 {
		t.Fatalf("ack mutations = %d, want 1", ackMutations)
	}
	if got := journalCount(t, f.h, deliveryID); got != journalBefore+1 {
		t.Fatalf("journal rows = %d, want %d", got, journalBefore+1)
	}
	status, cursor, _ := deliveryRow(t, f.h, deliveryID)
	if status != "acked" {
		t.Fatalf("delivery status = %q, want acked", status)
	}
	var ackCursor int64
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT mutation_seq FROM observer.observer_delivery_mutations
		 WHERE delivery_id = $1 AND mutation = 'ack'`, deliveryID).Scan(&ackCursor); err != nil {
		t.Fatalf("read ack mutation: %v", err)
	}
	if cursor != ackCursor {
		t.Fatalf("delivery_cursor = %d, want the ack mutation %d", cursor, ackCursor)
	}
}

// TestAPIAckDoesNotTouchTaskMesh verifies that deliveries and ack never write
// TaskMesh tables.
func TestAPIAckDoesNotTouchTaskMesh(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "taskmesh-watch", uuid.MustParse(fixtureProject))

	seedReviewState(f, t, "84000000-0000-4000-8000-000000000001",
		"85000000-0000-4000-8000-000000000001", fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC))
	pollOnce(f, t)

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
	page := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	var list deliveryListPayload
	decodeJSON(t, page, &list)
	if len(list.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(list.Deliveries))
	}
	ack := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+list.Deliveries[0].DeliveryID+"/ack", token,
		`{"request_key":"no-taskmesh"}`)
	if ack.Status != http.StatusOK {
		t.Fatalf("ack = %d: %s", ack.Status, ack.Body)
	}
	if after := readState(); after != before {
		t.Fatalf("TaskMesh changed: before %+v, after %+v", before, after)
	}
}

// TestAPILimitBoundaries verifies limit 1..200 and the exact-limit page end.
func TestAPILimitBoundaries(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "limit-check", uuid.MustParse(fixtureProject))

	base := time.Date(2026, 12, 9, 13, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		taskID := uuid.NewString()
		runID := uuid.NewString()
		head := strings.Repeat("b", 39) + string(rune('0'+i))
		seedReviewState(f, t, taskID, runID, fixtureProject, head, base.Add(time.Duration(i)*time.Second))
	}
	pollOnce(f, t)

	one := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?limit=1", token, "")
	var onePage snapshotPayload
	decodeJSON(t, one, &onePage)
	if one.Status != http.StatusOK || len(onePage.Tasks) != 1 || onePage.NextSnapshotCursor == nil {
		t.Fatalf("limit=1 page = %d, %d tasks, next %v", one.Status, len(onePage.Tasks), onePage.NextSnapshotCursor)
	}

	// A full page that is also the end of the version has a null cursor.
	exact := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?limit=2", token, "")
	var exactPage snapshotPayload
	decodeJSON(t, exact, &exactPage)
	if len(exactPage.Tasks) != 2 || exactPage.NextSnapshotCursor != nil {
		t.Fatalf("limit=2 exact page = %d tasks, next %v", len(exactPage.Tasks), exactPage.NextSnapshotCursor)
	}

	maxPage := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?limit=200", token, "")
	var maxSnapshot snapshotPayload
	decodeJSON(t, maxPage, &maxSnapshot)
	if maxPage.Status != http.StatusOK || len(maxSnapshot.Tasks) != 2 || maxSnapshot.NextSnapshotCursor != nil {
		t.Fatalf("limit=200 page = %d, %d tasks, next %v", maxPage.Status, len(maxSnapshot.Tasks), maxSnapshot.NextSnapshotCursor)
	}

	for _, limit := range []string{"0", "201"} {
		invalid := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?limit="+limit, token, "")
		if invalid.Status != http.StatusBadRequest ||
			!strings.Contains(string(invalid.Body), `"code":"invalid_request"`) {
			t.Fatalf("limit=%s = %d: %s", limit, invalid.Status, invalid.Body)
		}
	}

	deliveries := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath+"?limit=2", token, "")
	var deliveryPage deliveryListPayload
	decodeJSON(t, deliveries, &deliveryPage)
	if len(deliveryPage.Deliveries) != 2 || deliveryPage.NextDeliveryCursor != nil {
		t.Fatalf("exact deliveries page = %d, next %v",
			len(deliveryPage.Deliveries), deliveryPage.NextDeliveryCursor)
	}
}

// TestAPIRateLimitedAndContract verifies that the consumer endpoints answer
// 429 with rate_limited and that the published contract documents it.
func TestAPIRateLimitedAndContract(t *testing.T) {
	f := newObserverFixture(t)
	store := runtimeStore(t, f.h, nil)
	apiStore := obspostgres.NewAPI(f.h.Pool, "public")
	handler := httpapi.NewPublicHandler(httpapi.PublicOptions{
		Auth: store,
		Snapshots: snapshots.New(f.h.Pool, snapshots.Options{
			Schema: "public",
			TTL:    time.Hour,
			Enrich: apiStore.Enrich,
		}),
		Deliveries:  apiStore,
		RateLimiter: ratelimit.New(1, 1),
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	_, token := newAPIConsumer(t, store, "rate-limited", uuid.MustParse(fixtureProject))

	first := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
	if first.Status != http.StatusOK {
		t.Fatalf("first GET tasks = %d: %s", first.Status, first.Body)
	}
	second := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
	if second.Status != http.StatusTooManyRequests {
		t.Fatalf("second GET tasks = %d, want 429", second.Status)
	}
	var envelope struct {
		Code string `json:"code"`
	}
	decodeJSON(t, second, &envelope)
	if envelope.Code != "rate_limited" {
		t.Fatalf("code = %q, want rate_limited", envelope.Code)
	}

	raw, err := os.ReadFile("../../api/observer.openapi.yaml")
	if err != nil {
		t.Fatalf("read the OpenAPI contract: %v", err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(raw, &document); err != nil {
		t.Fatalf("parse the OpenAPI contract: %v", err)
	}
	components, ok := document["components"].(map[string]any)
	if !ok {
		t.Fatal("the contract has no components")
	}
	responses, ok := components["responses"].(map[string]any)
	if !ok || responses["TooManyRequests"] == nil {
		t.Fatal("the contract has no TooManyRequests response")
	}

	paths, ok := document["paths"].(map[string]any)
	if !ok {
		t.Fatal("the contract has no paths")
	}
	assertResponseRef := func(path, method, status, want string) {
		t.Helper()
		entry, ok := paths[path].(map[string]any)
		if !ok {
			t.Fatalf("path %s is missing", path)
		}
		operation, ok := entry[method].(map[string]any)
		if !ok {
			t.Fatalf("%s %s is missing", method, path)
		}
		operationResponses, ok := operation["responses"].(map[string]any)
		if !ok {
			t.Fatalf("%s %s has no responses", method, path)
		}
		response, ok := operationResponses[status].(map[string]any)
		if !ok {
			t.Fatalf("%s %s has no %s response", method, path, status)
		}
		ref, _ := response["$ref"].(string)
		if !strings.HasSuffix(ref, "/"+want) {
			t.Fatalf("%s %s %s ref = %q, want %s", method, path, status, ref, want)
		}
	}
	assertResponseRef("/v1/observer/tasks", "get", "429", "TooManyRequests")
	assertResponseRef("/v1/observer/deliveries", "get", "429", "TooManyRequests")
	assertResponseRef("/v1/observer/deliveries/{id}/ack", "post", "429", "TooManyRequests")
	assertResponseRef("/v1/observer/deliveries", "get", "403", "Forbidden")

	health, ok := paths["/v1/observer/healthz"].(map[string]any)
	if !ok {
		t.Fatal("healthz is missing")
	}
	healthGet, _ := health["get"].(map[string]any)
	healthResponses, _ := healthGet["responses"].(map[string]any)
	if _, exists := healthResponses["429"]; exists {
		t.Fatal("healthz must not document a 429 response")
	}
}

// TestObserverOpenAPIDocumentsContentRevisionFields verifies that the
// observer contract documents the additive content-revision fields of the
// snapshot item and of the dispatch claim response.
func TestObserverOpenAPIDocumentsContentRevisionFields(t *testing.T) {
	raw, err := os.ReadFile("../../api/observer.openapi.yaml")
	if err != nil {
		t.Fatalf("read the OpenAPI contract: %v", err)
	}
	var document struct {
		Components struct {
			Schemas map[string]struct {
				Properties map[string]any `yaml:"properties"`
			} `yaml:"schemas"`
		} `yaml:"components"`
	}
	if err := yaml.Unmarshal(raw, &document); err != nil {
		t.Fatalf("parse the OpenAPI contract: %v", err)
	}
	for schema, field := range map[string]string{
		"TaskSnapshotItem": "content_revision",
		"Claim":            "current_content_revision",
	} {
		entry, ok := document.Components.Schemas[schema]
		if !ok {
			t.Fatalf("schema %s is missing from observer.openapi.yaml", schema)
		}
		if _, ok := entry.Properties[field]; !ok {
			t.Errorf("schema %s must document property %s", schema, field)
		}
	}
}
