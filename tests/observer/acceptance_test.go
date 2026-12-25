//go:build integration

package observer_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"gopkg.in/yaml.v3"

	observerApp "github.com/taskmesh/taskmesh/internal/observer/app"
	observerauth "github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/dispatch"
	"github.com/taskmesh/taskmesh/internal/observer/events"
	"github.com/taskmesh/taskmesh/internal/observer/httpapi"
	"github.com/taskmesh/taskmesh/internal/observer/reconcile"
	"github.com/taskmesh/taskmesh/internal/observer/snapshots"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

// runtimeRoleTestDSN builds a DSN that connects as the observer runtime role.
func runtimeRoleTestDSN(t *testing.T, h *testkit.Harness) string {
	t.Helper()

	options := "-c role=" + testkit.RuntimeRole
	if strings.HasPrefix(h.DSN, "postgres://") || strings.HasPrefix(h.DSN, "postgresql://") {
		parsed, err := url.Parse(h.DSN)
		if err != nil {
			t.Fatalf("parse the test DSN: %v", err)
		}
		query := parsed.Query()
		query.Set("options", options)
		parsed.RawQuery = strings.ReplaceAll(query.Encode(), "+", "%20")
		return parsed.String()
	}

	fields := strings.Fields(h.DSN)
	out := make([]string, 0, len(fields)+1)
	for _, field := range fields {
		if strings.HasPrefix(field, "options=") {
			continue
		}
		out = append(out, field)
	}
	out = append(out, "options='"+options+"'")
	return strings.Join(out, " ")
}

type acceptanceService struct {
	publicURL string
	adminURL  string
	stop      func()
}

// startAcceptanceService runs the real observer service in-process against
// the temporary database. The returned stop function closes both listeners and
// the database pool; a second service can then be started on the same database.
func startAcceptanceService(t *testing.T, dsn string, pollInterval time.Duration) *acceptanceService {
	t.Helper()

	cfg := serviceConfig(dsn)
	cfg.Poll.Interval = pollInterval
	cfg.Poll.Batch = 200

	application, err := observerApp.New(context.Background(), cfg, discardLogger())
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := application.Listen(); err != nil {
		application.Close()
		t.Fatalf("Listen: %v", err)
	}

	publicURL := "http://" + application.PublicAddr()
	adminURL := "http://" + application.AdminAddr()
	serveCtx, cancel := context.WithCancel(context.Background())
	serveErr := make(chan error, 1)
	go func() { serveErr <- application.Serve(serveCtx) }()

	stopped := false
	stop := func() {
		if stopped {
			return
		}
		stopped = true
		cancel()
		select {
		case err := <-serveErr:
			if err != nil {
				t.Errorf("Serve: %v", err)
			}
		case <-time.After(10 * time.Second):
			t.Errorf("Serve did not return after cancel")
		}
		application.Close()
	}
	t.Cleanup(stop)
	return &acceptanceService{publicURL: publicURL, adminURL: adminURL, stop: stop}
}

func acceptanceWait(t *testing.T, what string, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func queryStringAsRole(t *testing.T, h *testkit.Harness, role, query string, args ...any) string {
	t.Helper()

	ctx := context.Background()
	tx, err := h.Pool.Begin(ctx)
	if err != nil {
		t.Fatalf("begin role transaction: %v", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, "SET LOCAL ROLE "+role); err != nil {
		t.Fatalf("SET LOCAL ROLE %s: %v", role, err)
	}
	var value string
	if err := tx.QueryRow(ctx, query, args...).Scan(&value); err != nil {
		t.Fatalf("query as %s: %v", role, err)
	}
	return value
}

// startAcceptanceDispatchAPI builds the public handler with dispatch enabled
// and the supplied logger, so acceptance tests can observe claim/ack logs.
func startAcceptanceDispatchAPI(t *testing.T, f *observerFixture,
	logger *slog.Logger) (*httptest.Server, *observerauth.Store) {
	t.Helper()

	store := runtimeStore(t, f.h, logger)
	apiStore := obspostgres.NewAPI(f.h.Pool, "public")
	dispatches := dispatch.New(obspostgres.NewDispatch(f.h.Pool, "public"),
		dispatch.Options{TTL: 30 * time.Minute})
	handler := httpapi.NewPublicHandler(httpapi.PublicOptions{
		Auth: store,
		Snapshots: snapshots.New(f.h.Pool, snapshots.Options{
			Schema: "public",
			TTL:    time.Hour,
			Enrich: apiStore.Enrich,
		}),
		Deliveries: apiStore,
		Dispatches: dispatches,
		Logger:     logger,
	})
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	return server, store
}

// TestAcceptanceACC001CrossProjectIsolation verifies the dispatch part of
// ACC-OBS-001: a consumer of project A cannot claim events or deliveries of
// project B and receives no project B data.
func TestAcceptanceACC001CrossProjectIsolation(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	alpha := uuid.MustParse(fixtureProject)
	beta := uuid.MustParse(fixtureSecondProject)
	_, alphaToken := newAPIConsumer(t, store, "acc001-alpha", alpha)
	_, betaToken := newAPIConsumer(t, store, "acc001-beta", beta)

	base := time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	const alphaTask = "f1000000-0000-4000-8000-000000000001"
	const alphaRun = "f2000000-0000-4000-8000-000000000001"
	const betaTask = "f1000000-0000-4000-8000-000000000002"
	const betaRun = "f2000000-0000-4000-8000-000000000002"
	seedReviewState(f, t, alphaTask, alphaRun, fixtureProject, fixtureHeadA, base)
	seedReviewState(f, t, betaTask, betaRun, fixtureSecondProject, fixtureHeadB, base.Add(time.Second))
	pollOnce(f, t)

	betaEvent := loadEvent(t, f.h, betaTask)
	alphaTasks := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, alphaToken, "")
	if alphaTasks.Status != http.StatusOK {
		t.Fatalf("alpha GET tasks = %d: %s", alphaTasks.Status, alphaTasks.Body)
	}
	var snapshot snapshotPayload
	decodeJSON(t, alphaTasks, &snapshot)
	if len(snapshot.Tasks) != 1 || snapshot.Tasks[0].TaskID != alphaTask {
		t.Fatalf("alpha snapshot = %+v, want only %s", snapshot.Tasks, alphaTask)
	}
	if bytes.Contains(alphaTasks.Body, []byte(betaTask)) ||
		bytes.Contains(alphaTasks.Body, []byte(fixtureHeadB)) {
		t.Fatalf("alpha snapshot leaked project beta data: %s", alphaTasks.Body)
	}

	alphaDeliveries := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, alphaToken, "")
	if alphaDeliveries.Status != http.StatusOK {
		t.Fatalf("alpha GET deliveries = %d: %s", alphaDeliveries.Status, alphaDeliveries.Body)
	}
	var list deliveryListPayload
	decodeJSON(t, alphaDeliveries, &list)
	if len(list.Deliveries) != 1 || list.Deliveries[0].Event.TaskID != alphaTask {
		t.Fatalf("alpha deliveries = %+v", list.Deliveries)
	}
	if bytes.Contains(alphaDeliveries.Body, []byte(betaTask)) ||
		bytes.Contains(alphaDeliveries.Body, []byte(betaEvent.EventKey)) {
		t.Fatalf("alpha deliveries leaked project beta data: %s", alphaDeliveries.Body)
	}

	// A claim by event_id of another project is forbidden (no existence leak
	// beyond the allowlist) and its response carries no project B data.
	crossClaim := claimByEvent(t, server, alphaToken, "acc001-cross", betaEvent.EventID,
		fullExpected(betaRun, fixtureHeadB))
	requireError(t, crossClaim, http.StatusForbidden, "forbidden")
	for _, secret := range []string{betaTask, betaEvent.EventKey, fixtureHeadB} {
		if bytes.Contains(crossClaim.Body, []byte(secret)) {
			t.Fatalf("forbidden claim response leaked %q: %s", secret, crossClaim.Body)
		}
	}

	// A foreign delivery of project B is not found for the alpha consumer.
	betaDeliveries := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, betaToken, "")
	var betaList deliveryListPayload
	decodeJSON(t, betaDeliveries, &betaList)
	if betaDeliveries.Status != http.StatusOK || len(betaList.Deliveries) != 1 ||
		betaList.Deliveries[0].Event.TaskID != betaTask {
		t.Fatalf("beta deliveries = %d %+v", betaDeliveries.Status, betaList.Deliveries)
	}
	foreignDelivery := claimByDelivery(t, server, alphaToken, "acc001-cross-delivery",
		betaList.Deliveries[0].DeliveryID, fullExpected(betaRun, fixtureHeadB))
	requireError(t, foreignDelivery, http.StatusNotFound, "not_found")

	unknownEvent := claimByEvent(t, server, alphaToken, "acc001-unknown", uuid.NewString(),
		fullExpected(alphaRun, fixtureHeadA))
	requireError(t, unknownEvent, http.StatusNotFound, "not_found")
}

// TestAcceptanceACC004RestartPreservesOutbox verifies ACC-OBS-004: a source
// cursor or tasks.updated_at change without a fingerprint change creates no
// duplicate event, and restarting the service preserves pending/delivered
// deliveries, durable cursors and event keys.
func TestAcceptanceACC004RestartPreservesOutbox(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()
	store := runtimeStore(t, f.h, nil)
	project := uuid.MustParse(fixtureProject)
	consumerA, tokenA := newAPIConsumer(t, store, "acc004-a", project)
	consumerB, tokenB := newAPIConsumer(t, store, "acc004-b", project)

	const taskID = "f3000000-0000-4000-8000-000000000001"
	const runID = "f4000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 11, 10, 0, 0, 0, time.UTC))

	dsn := runtimeRoleTestDSN(t, f.h)
	first := startAcceptanceService(t, dsn, 25*time.Millisecond)
	acceptanceWait(t, "the two consumer deliveries", func() bool {
		return f.h.CountRows("observer.observer_deliveries") == 2
	})
	acceptanceWait(t, "the durable read cursor", func() bool {
		var cursor *int64
		if err := f.h.Pool.QueryRow(ctx,
			`SELECT read_cursor FROM observer.observer_state WHERE id = 1`).Scan(&cursor); err != nil {
			return false
		}
		return cursor != nil && *cursor > 0
	})

	firstServer := &httptest.Server{URL: first.publicURL}
	delivered := apiRequest(t, firstServer, http.MethodGet, httpapi.DeliveriesPath, tokenB, "")
	if delivered.Status != http.StatusOK {
		t.Fatalf("GET deliveries for B = %d: %s", delivered.Status, delivered.Body)
	}
	var page deliveryListPayload
	decodeJSON(t, delivered, &page)
	if len(page.Deliveries) != 1 || page.Deliveries[0].Status != "delivered" {
		t.Fatalf("consumer B deliveries = %+v", page.Deliveries)
	}

	var eventID, eventKey, sourceCursor string
	var eventCount int
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_events`).Scan(&eventCount); err != nil {
		t.Fatalf("count events: %v", err)
	}
	if eventCount != 1 {
		t.Fatalf("events = %d, want 1", eventCount)
	}
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT event_id::text, event_key, source_cursor FROM observer.observer_events WHERE task_id = $1`,
		taskID).Scan(&eventID, &eventKey, &sourceCursor); err != nil {
		t.Fatalf("load event: %v", err)
	}
	var readCursor int64
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT read_cursor FROM observer.observer_state WHERE id = 1`).Scan(&readCursor); err != nil {
		t.Fatalf("read durable cursor: %v", err)
	}

	type deliverySnapshot struct {
		status string
		cursor int64
	}
	readDeliveries := func() map[string]deliverySnapshot {
		rows, err := f.h.Pool.Query(ctx,
			`SELECT delivery_id, status, delivery_cursor FROM observer.observer_deliveries
			 WHERE consumer_id = ANY($1::text[])`, []string{consumerA.ID, consumerB.ID})
		if err != nil {
			t.Fatalf("read deliveries: %v", err)
		}
		defer rows.Close()
		out := map[string]deliverySnapshot{}
		for rows.Next() {
			var id string
			var value deliverySnapshot
			if err := rows.Scan(&id, &value.status, &value.cursor); err != nil {
				t.Fatalf("scan delivery: %v", err)
			}
			out[id] = value
		}
		if err := rows.Err(); err != nil {
			t.Fatalf("iterate deliveries: %v", err)
		}
		return out
	}
	before := readDeliveries()
	pendingA, deliveredB := "", ""
	for id, value := range before {
		switch value.status {
		case "pending":
			pendingA = id
		case "delivered":
			deliveredB = id
		}
	}
	if pendingA == "" || deliveredB == "" {
		t.Fatalf("delivery states before restart = %+v, want one pending and one delivered", before)
	}

	first.stop()

	// tasks.updated_at changes the snapshot source_cursor, but the state
	// fingerprint is unchanged: reconciliation must not create a duplicate.
	f.h.Exec(`UPDATE tasks SET updated_at = now() + interval '1 hour' WHERE id = $1`, taskID)
	reconciler := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 50})
	result, err := reconciler.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile after updated_at change: %v", err)
	}
	if result.Events != 0 || result.Deliveries != 0 {
		t.Fatalf("updated_at change created work: %+v", result)
	}
	if got := f.h.CountRows("observer.observer_events"); got != 1 {
		t.Fatalf("events after reconciliation = %d, want 1", got)
	}
	var afterKey string
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT event_key FROM observer.observer_events WHERE event_id = $1`, eventID).Scan(&afterKey); err != nil {
		t.Fatalf("reload event key: %v", err)
	}
	if afterKey != eventKey {
		t.Fatalf("event_key changed after reconciliation: %q -> %q", eventKey, afterKey)
	}

	// Restart the service in-process on the same database.
	second := startAcceptanceService(t, dsn, 25*time.Millisecond)
	acceptanceWait(t, "the restarted service readiness", func() bool {
		response, err := http.Get(second.adminURL + httpapi.ReadyPath)
		if err != nil {
			return false
		}
		defer response.Body.Close()
		return response.StatusCode == http.StatusOK
	})

	var eventsNow int
	var keyNow string
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT count(*) FROM observer.observer_events`).Scan(&eventsNow); err != nil {
		t.Fatalf("count events after restart: %v", err)
	}
	if eventsNow != 1 {
		t.Fatalf("events after restart = %d, want 1", eventsNow)
	}
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT event_key FROM observer.observer_events WHERE task_id = $1`, taskID).Scan(&keyNow); err != nil {
		t.Fatalf("load event after restart: %v", err)
	}
	if keyNow != eventKey {
		t.Fatalf("event_key after restart = %q, want %q", keyNow, eventKey)
	}
	var cursorNow int64
	if err := f.h.Pool.QueryRow(ctx,
		`SELECT read_cursor FROM observer.observer_state WHERE id = 1`).Scan(&cursorNow); err != nil {
		t.Fatalf("read durable cursor after restart: %v", err)
	}
	if cursorNow != readCursor {
		t.Fatalf("durable cursor after restart = %d, want %d", cursorNow, readCursor)
	}
	after := readDeliveries()
	if len(after) != 2 {
		t.Fatalf("deliveries after restart = %d, want 2", len(after))
	}
	if after[pendingA].status != "pending" || after[pendingA].cursor != before[pendingA].cursor {
		t.Fatalf("pending delivery changed across restart: %+v -> %+v",
			before[pendingA], after[pendingA])
	}
	if after[deliveredB].status != "delivered" || after[deliveredB].cursor != before[deliveredB].cursor {
		t.Fatalf("delivered delivery changed across restart: %+v -> %+v",
			before[deliveredB], after[deliveredB])
	}

	secondServer := &httptest.Server{URL: second.publicURL}
	// The pending delivery is still available after the restart.
	restored := apiRequest(t, secondServer, http.MethodGet, httpapi.DeliveriesPath, tokenA, "")
	if restored.Status != http.StatusOK {
		t.Fatalf("GET deliveries after restart = %d: %s", restored.Status, restored.Body)
	}
	var restoredPage deliveryListPayload
	decodeJSON(t, restored, &restoredPage)
	if len(restoredPage.Deliveries) != 1 || restoredPage.Deliveries[0].DeliveryID != pendingA ||
		restoredPage.Deliveries[0].Event.EventKey != eventKey {
		t.Fatalf("restored deliveries = %+v, want delivery %s with event %s",
			restoredPage.Deliveries, pendingA, eventKey)
	}
	// The snapshot still restores the task with the same canonical event key.
	snapshotResult := apiRequest(t, secondServer, http.MethodGet, httpapi.TasksPath, tokenA, "")
	if snapshotResult.Status != http.StatusOK {
		t.Fatalf("GET tasks after restart = %d: %s", snapshotResult.Status, snapshotResult.Body)
	}
	var restoredSnapshot snapshotPayload
	decodeJSON(t, snapshotResult, &restoredSnapshot)
	if len(restoredSnapshot.Tasks) != 1 ||
		restoredSnapshot.Tasks[0].TaskID != taskID ||
		restoredSnapshot.Tasks[0].EventKey != eventKey {
		t.Fatalf("restored snapshot = %+v, want %s with %s",
			restoredSnapshot.Tasks, taskID, eventKey)
	}
}

// TestAcceptanceACC005LostDeliveryCursor verifies the server part of
// ACC-OBS-005: a client that lost its delivery cursor re-reads unacked
// deliveries, deduplicates by event_key and restores tasks through snapshot.
func TestAcceptanceACC005LostDeliveryCursor(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "acc005", uuid.MustParse(fixtureProject))

	base := time.Date(2026, 12, 11, 11, 0, 0, 0, time.UTC)
	const task1 = "f5000000-0000-4000-8000-000000000001"
	const run1 = "f6000000-0000-4000-8000-000000000001"
	const task2 = "f5000000-0000-4000-8000-000000000002"
	const run2 = "f6000000-0000-4000-8000-000000000002"
	seedReviewState(f, t, task1, run1, fixtureProject, fixtureHeadA, base)
	seedReviewState(f, t, task2, run2, fixtureProject, fixtureHeadB, base.Add(time.Second))
	pollOnce(f, t)

	first := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	if first.Status != http.StatusOK {
		t.Fatalf("GET deliveries = %d: %s", first.Status, first.Body)
	}
	var firstPage deliveryListPayload
	decodeJSON(t, first, &firstPage)
	if len(firstPage.Deliveries) != 2 {
		t.Fatalf("deliveries = %d, want 2", len(firstPage.Deliveries))
	}
	keys := map[string]bool{}
	for _, delivery := range firstPage.Deliveries {
		if keys[delivery.Event.EventKey] {
			t.Fatalf("duplicate event_key %q in the delivery list", delivery.Event.EventKey)
		}
		keys[delivery.Event.EventKey] = true
	}

	// Snapshot restores the tasks with the same canonical identities.
	snapshotResult := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
	if snapshotResult.Status != http.StatusOK {
		t.Fatalf("GET tasks = %d: %s", snapshotResult.Status, snapshotResult.Body)
	}
	var snapshot snapshotPayload
	decodeJSON(t, snapshotResult, &snapshot)
	if len(snapshot.Tasks) != 2 {
		t.Fatalf("snapshot tasks = %d, want 2", len(snapshot.Tasks))
	}
	for _, task := range snapshot.Tasks {
		if !keys[task.EventKey] {
			t.Fatalf("snapshot task event_key %q is not in the delivery list", task.EventKey)
		}
	}

	// Ack one delivery; the other stays unacked.
	firstID := firstPage.Deliveries[0].DeliveryID
	secondID := firstPage.Deliveries[1].DeliveryID
	ack := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+firstID+"/ack", token, `{"request_key":"acc005-ack"}`)
	if ack.Status != http.StatusOK {
		t.Fatalf("ack = %d: %s", ack.Status, ack.Body)
	}

	// Simulated loss of the client delivery cursor: GET without `after`
	// returns the latest state of every delivery, including the unacked one.
	replayed := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	if replayed.Status != http.StatusOK {
		t.Fatalf("GET deliveries without cursor = %d: %s", replayed.Status, replayed.Body)
	}
	var replayPage deliveryListPayload
	decodeJSON(t, replayed, &replayPage)
	if len(replayPage.Deliveries) != 2 {
		t.Fatalf("replayed deliveries = %d, want 2", len(replayPage.Deliveries))
	}
	statuses := map[string]string{}
	replayKeys := map[string]bool{}
	for _, delivery := range replayPage.Deliveries {
		statuses[delivery.DeliveryID] = delivery.Status
		if replayKeys[delivery.Event.EventKey] {
			t.Fatalf("duplicate event_key %q after cursor loss", delivery.Event.EventKey)
		}
		replayKeys[delivery.Event.EventKey] = true
	}
	if statuses[firstID] != "acked" || statuses[secondID] != "delivered" {
		t.Fatalf("delivery states after cursor loss = %v, want acked/delivered", statuses)
	}
	if got := f.h.CountRows("observer.observer_deliveries"); got != 2 {
		t.Fatalf("stored deliveries = %d, want 2", got)
	}

	// A valid delivery cursor beyond the last mutation is an empty lower
	// bound; it must not lose the unacked delivery for the next normal GET.
	staleCursor := apiRequest(t, server, http.MethodGet,
		httpapi.DeliveriesPath+"?after=dlv1_"+encodeSeq(t, 99999999), token, "")
	if staleCursor.Status != http.StatusOK {
		t.Fatalf("GET deliveries with stale after = %d: %s", staleCursor.Status, staleCursor.Body)
	}
	var stalePage deliveryListPayload
	decodeJSON(t, staleCursor, &stalePage)
	if len(stalePage.Deliveries) != 0 || stalePage.NextDeliveryCursor != nil {
		t.Fatalf("stale cursor page = %d deliveries, next %v",
			len(stalePage.Deliveries), stalePage.NextDeliveryCursor)
	}
	afterStale := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	if afterStale.Status != http.StatusOK {
		t.Fatalf("GET deliveries after stale cursor = %d: %s", afterStale.Status, afterStale.Body)
	}
	var afterStalePage deliveryListPayload
	decodeJSON(t, afterStale, &afterStalePage)
	if len(afterStalePage.Deliveries) != 2 {
		t.Fatalf("deliveries after stale cursor = %d, want 2", len(afterStalePage.Deliveries))
	}
	for _, delivery := range afterStalePage.Deliveries {
		if delivery.DeliveryID == secondID && delivery.Status != "delivered" {
			t.Fatalf("unacked delivery %s state = %q, want delivered", secondID, delivery.Status)
		}
	}

	// A repeated poll does not duplicate events or deliveries.
	pollOnce(f, t)
	if got := f.h.CountRows("observer.observer_events"); got != 2 {
		t.Fatalf("events after repeated poll = %d, want 2", got)
	}
	if got := f.h.CountRows("observer.observer_deliveries"); got != 2 {
		t.Fatalf("deliveries after repeated poll = %d, want 2", got)
	}
}

// TestAcceptanceACC007TwoConsumersClaimSameResult verifies ACC-OBS-007: two
// consumers see the same review_ready and claim the same result through their
// own deliveries; exactly one active claim is created.
func TestAcceptanceACC007TwoConsumersClaimSameResult(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	consumerA, tokenA := newAPIConsumer(t, store, "acc007-a", project)
	consumerB, tokenB := newAPIConsumer(t, store, "acc007-b", project)

	const taskID = "f7000000-0000-4000-8000-000000000001"
	const runID = "f8000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 11, 12, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)
	deliveryA := deliveryFor(t, f.h, consumerA.ID, event.EventID)
	deliveryB := deliveryFor(t, f.h, consumerB.ID, event.EventID)
	if deliveryA == deliveryB {
		t.Fatal("two consumers received the same delivery")
	}

	expected := fullExpected(runID, fixtureHeadA)
	winner := claimByDelivery(t, server, tokenA, "acc007-claim-a", deliveryA, expected)
	if winner.Status != http.StatusOK {
		t.Fatalf("claim A = %d: %s", winner.Status, winner.Body)
	}
	var claim claimResponse
	decodeJSON(t, winner, &claim)

	loser := claimByDelivery(t, server, tokenB, "acc007-claim-b", deliveryB, expected)
	requireError(t, loser, http.StatusConflict, "already_claimed")

	var all, active int
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT count(*), count(*) FILTER (WHERE status = 'active')
		 FROM observer.observer_dispatch_claims WHERE event_id = $1`,
		event.EventID).Scan(&all, &active); err != nil {
		t.Fatalf("count claims: %v", err)
	}
	if all != 1 || active != 1 {
		t.Fatalf("claims = %d total / %d active, want 1/1", all, active)
	}
	var activeResultKey string
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT result_key FROM observer.observer_dispatch_claims WHERE claim_id = $1`,
		claim.ClaimID).Scan(&activeResultKey); err != nil {
		t.Fatalf("read result_key: %v", err)
	}
	wantKey := taskID + "|" + runID + "|7|" + fixtureHeadA
	if activeResultKey != wantKey {
		t.Fatalf("active result_key = %q, want %q", activeResultKey, wantKey)
	}
}

// TestAcceptanceACC008LiveChecks covers ACC-OBS-008: tasks.current_run_id is
// not used, a stale expected result is stale_revision without supersede, and a
// review_ready left after changes_requested is task_not_reviewable and
// superseded.
func TestAcceptanceACC008LiveChecks(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	project := uuid.MustParse(fixtureProject)
	consumer, token := newAPIConsumer(t, store, "acc008", project)

	const taskID = "f9000000-0000-4000-8000-000000000001"
	const runID = "fa000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 11, 13, 0, 0, 0, time.UTC))
	pollOnce(f, t)
	event := loadEvent(t, f.h, taskID)
	delivery := deliveryFor(t, f.h, consumer.ID, event.EventID)

	var currentRunID *string
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT current_run_id::text FROM tasks WHERE id = $1`, taskID).Scan(&currentRunID); err != nil {
		t.Fatalf("read current_run_id: %v", err)
	}
	if currentRunID != nil {
		t.Fatalf("fixture current_run_id = %v, want NULL", *currentRunID)
	}

	// A mismatching expected result is stale_revision and creates no claim.
	staleExpected := claimByDelivery(t, server, token, "acc008-stale-expected",
		delivery, fullExpected(runID, fixtureHeadB))
	requireError(t, staleExpected, http.StatusConflict, "stale_revision")
	if claims := claimCount(t, f.h, event.EventID); claims != 0 {
		t.Fatalf("stale_revision created %d claims", claims)
	}
	if eventSupersededAt(t, f.h, event.EventID) != nil {
		t.Fatal("stale_revision superseded the event")
	}

	// The canonical reviewed run is used even with current_run_id = NULL.
	claimed := claimByDelivery(t, server, token, "acc008-claim", delivery,
		fullExpected(runID, fixtureHeadA))
	if claimed.Status != http.StatusOK {
		t.Fatalf("claim with current_run_id NULL = %d: %s", claimed.Status, claimed.Body)
	}
	var claim claimResponse
	decodeJSON(t, claimed, &claim)
	if claim.RunID != runID || claim.ReviewedRunID != runID || claim.RunTaskRevision != 7 {
		t.Fatalf("claim result = %+v, want run %s revision 7", claim, runID)
	}

	// Old review_ready after changes_requested: the TaskMesh status is no
	// longer review, so the claim is rejected and event/delivery superseded.
	const staleTask = "f9000000-0000-4000-8000-000000000002"
	const staleRun = "fa000000-0000-4000-8000-000000000002"
	seedReviewState(f, t, staleTask, staleRun, fixtureProject, fixtureHeadB,
		time.Date(2026, 12, 11, 13, 5, 0, 0, time.UTC))
	pollOnce(f, t)
	staleEvent := loadEvent(t, f.h, staleTask)
	staleDelivery := deliveryFor(t, f.h, consumer.ID, staleEvent.EventID)
	f.h.SetTaskStatus(staleTask, "ready", time.Now().UTC().Add(time.Minute))

	rejected := claimByDelivery(t, server, token, "acc008-changes-requested",
		staleDelivery, fullExpected(staleRun, fixtureHeadB))
	requireError(t, rejected, http.StatusConflict, "task_not_reviewable")
	if claims := claimCount(t, f.h, staleEvent.EventID); claims != 0 {
		t.Fatalf("stale review_ready created %d claims", claims)
	}
	if eventSupersededAt(t, f.h, staleEvent.EventID) == nil {
		t.Fatal("stale review_ready event was not superseded")
	}
	if _, _, at := deliveryState(t, f.h, staleDelivery); at == nil {
		t.Fatal("stale review_ready delivery was not superseded")
	}
}

// TestAcceptanceACC011RuntimeRoleAndAPISurface covers ACC-OBS-011: the runtime
// role cannot read or mutate TaskMesh tables, the five views expose metadata
// only, and the observer API/OpenAPI contains only observer endpoints.
func TestAcceptanceACC011RuntimeRoleAndAPISurface(t *testing.T) {
	f := newObserverFixture(t)

	tables := []struct {
		name   string
		column string
	}{
		{"tasks", "title"},
		{"task_runs", "status"},
		{"task_events", "type"},
		{"task_reviews", "decision"},
		{"run_git_results", "result_ref"},
	}
	for _, table := range tables {
		qualified := "public." + table.name
		requireSQLState(t, f.h.ExecAsRole(testkit.RuntimeRole,
			"SELECT count(*) FROM "+qualified), "42501")
		requireSQLState(t, f.h.ExecAsRole(testkit.RuntimeRole,
			"INSERT INTO "+qualified+" SELECT * FROM "+qualified), "42501")
		requireSQLState(t, f.h.ExecAsRole(testkit.RuntimeRole,
			"UPDATE "+qualified+" SET "+table.column+" = "+table.column), "42501")
		requireSQLState(t, f.h.ExecAsRole(testkit.RuntimeRole,
			"DELETE FROM "+qualified), "42501")
		requireSQLState(t, f.h.ExecAsRole(testkit.RuntimeRole,
			"TRUNCATE TABLE "+qualified), "42501")
		requireSQLState(t, f.h.ExecAsRole(testkit.RuntimeRole,
			"ALTER TABLE "+qualified+" ADD COLUMN observer_acceptance_forbidden integer"), "42501")
	}
	requireSQLState(t, f.h.ExecAsRole(testkit.RuntimeRole,
		"CREATE TABLE public.observer_acceptance_forbidden (id integer)"), "42501")

	// The five views expose only the agreed metadata columns.
	const forbidden = `ARRAY['instructions','acceptance_criteria','context','task_snapshot','result','checks']`
	var leakedColumns int
	if err := f.h.Pool.QueryRow(context.Background(), `
		SELECT count(*) FROM information_schema.columns
		WHERE table_schema = 'public'
		  AND table_name = ANY(ARRAY[
		      'observer_project_metadata','observer_task_metadata','observer_run_metadata',
		      'observer_run_git_metadata','observer_event_metadata'])
		  AND column_name = ANY(`+forbidden+`)`).Scan(&leakedColumns); err != nil {
		t.Fatalf("check view columns: %v", err)
	}
	if leakedColumns != 0 {
		t.Fatalf("views expose %d sensitive columns", leakedColumns)
	}

	// Free text stored in those fields is unreachable through the views even
	// by the runtime role.
	const marker = "OBS-ACC-011-SECRET-MARKER-77b1"
	const taskID = "fb000000-0000-4000-8000-000000000001"
	const runID = "fc000000-0000-4000-8000-000000000001"
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required",
		UpdatedAt: time.Date(2026, 12, 11, 14, 0, 0, 0, time.UTC),
	})
	f.seedRunWithGit(t, runID, taskID, 1, 7, fixtureHeadA)
	f.h.Exec(`UPDATE tasks SET instructions = $1,
		acceptance_criteria = jsonb_build_array($1::text),
		context = jsonb_build_object('note', $1::text) WHERE id = $2`, marker, taskID)
	f.h.Exec(`UPDATE task_runs SET task_snapshot = jsonb_build_object('instructions', $1::text),
		result = jsonb_build_object('summary', $1::text) WHERE id = $2`, marker, runID)
	f.h.Exec(`UPDATE run_git_results SET checks = jsonb_build_array(jsonb_build_object('name', $1::text))
		WHERE run_id = $2`, marker, runID)
	f.h.Exec(`INSERT INTO task_events (task_id, run_id, type, data)
		VALUES ($1, $2, 'task.progress', jsonb_build_object('note', $3::text))`, taskID, runID, marker)

	for _, view := range []string{
		"observer_project_metadata", "observer_task_metadata", "observer_run_metadata",
		"observer_run_git_metadata", "observer_event_metadata",
	} {
		payload := queryStringAsRole(t, f.h, testkit.RuntimeRole,
			`SELECT coalesce(string_agg(row_to_json(v)::text, ' '), '') FROM public.`+view+` AS v`)
		if strings.Contains(payload, marker) {
			t.Fatalf("view %s exposes sensitive text", view)
		}
	}

	// The observer handler has no TaskMesh mutation endpoints: unknown paths
	// answer 404, including TaskMesh review/requeue/cancel/claim paths.
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	_, token := newAPIConsumer(t, store, "acc011", uuid.MustParse(fixtureProject))
	taskPath := "/v1/tasks/" + taskID
	for _, probe := range []struct {
		method string
		path   string
	}{
		{http.MethodPost, taskPath + "/review"},
		{http.MethodPost, taskPath + "/requeue"},
		{http.MethodPost, taskPath + "/cancel"},
		{http.MethodPost, "/v1/runs/" + runID + "/claim"},
		{http.MethodPost, httpapi.TasksPath},
		{http.MethodGet, "/v1/observer/reviews"},
		{http.MethodPost, "/v1/observer/admin/bootstrap"},
	} {
		result := apiRequest(t, server, probe.method, probe.path, token, `{}`)
		if result.Status != http.StatusNotFound {
			t.Fatalf("%s %s = %d: %s, want 404", probe.method, probe.path, result.Status, result.Body)
		}
	}

	// The OpenAPI contract lists exactly the observer API paths.
	raw, err := os.ReadFile("../../api/observer.openapi.yaml")
	if err != nil {
		t.Fatalf("read the OpenAPI contract: %v", err)
	}
	var document map[string]any
	if err := yaml.Unmarshal(raw, &document); err != nil {
		t.Fatalf("parse the OpenAPI contract: %v", err)
	}
	paths, ok := document["paths"].(map[string]any)
	if !ok {
		t.Fatal("the contract has no paths")
	}
	expectedPaths := map[string]bool{
		"/v1/observer/healthz":                   true,
		"/v1/observer/tasks":                     true,
		"/v1/observer/deliveries":                true,
		"/v1/observer/deliveries/{id}/ack":       true,
		"/v1/observer/dispatches/claim":          true,
		"/v1/observer/dispatches":                true,
		"/v1/observer/dispatches/{id}/heartbeat": true,
		"/v1/observer/dispatches/{id}/release":   true,
		"/v1/observer/dispatches/{id}/complete":  true,
	}
	if len(paths) != len(expectedPaths) {
		t.Fatalf("OpenAPI paths = %d, want %d: %v", len(paths), len(expectedPaths), paths)
	}
	for path := range paths {
		if !expectedPaths[path] {
			t.Fatalf("OpenAPI contains an unexpected path %q", path)
		}
		for _, forbiddenFragment := range []string{"/v1/tasks", "/v1/runs", "review", "requeue", "cancel"} {
			if strings.Contains(path, forbiddenFragment) {
				t.Fatalf("OpenAPI path %q exposes a TaskMesh operation", path)
			}
		}
	}
}

// TestAcceptanceACC013SecretsNeverInPayloadOrLogs verifies ACC-OBS-013: a
// secret marker in task instructions/criteria/context, run snapshot/result/
// checks, artifact metadata and audit payload never reaches observer payloads,
// API responses or logs.
func TestAcceptanceACC013SecretsNeverInPayloadOrLogs(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	f := newObserverFixture(t)
	server, store := startAcceptanceDispatchAPI(t, f, logger)
	_, token := newAPIConsumer(t, store, "acc013", uuid.MustParse(fixtureProject))

	const marker = "OBS-ACC-013-SECRET-MARKER-91c4"
	const taskID = "fd000000-0000-4000-8000-000000000001"
	const runID = "fe000000-0000-4000-8000-000000000001"
	const invalidTaskID = "fd000000-0000-4000-8000-000000000002"
	const invalidRunID = "fe000000-0000-4000-8000-000000000002"
	base := time.Date(2026, 12, 11, 15, 0, 0, 0, time.UTC)
	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required",
		Revision: 8, UpdatedAt: base,
	})
	f.seedRunWithGit(t, runID, taskID, 1, 7, fixtureHeadA)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runID, Type: "task.reviewed",
		Data: map[string]any{
			"status":       "review",
			"instructions": marker,
			"prompt":       marker,
			"diff":         "diff --git a/" + marker,
			"token":        marker,
		},
		CreatedAt: base,
	})
	// A second task with a non-canonical state triggers the reconcile Warn
	// path; the test uses this non-secret state to prove that logs are
	// captured and still contain no marker.
	f.h.SeedTask(testkit.TaskSeed{
		ID: invalidTaskID, ProjectID: fixtureProject, Status: "review",
		ReviewPolicy: "required", Revision: 8, UpdatedAt: base.Add(time.Second),
	})
	f.seedRunWithGit(t, invalidRunID, invalidTaskID, 1, 7, "abc1234")
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: invalidTaskID, RunID: invalidRunID, Type: "task.reviewed",
		Data: map[string]any{"status": "review"}, CreatedAt: base.Add(time.Second),
	})
	f.h.Exec(`UPDATE tasks SET instructions = $1,
		acceptance_criteria = jsonb_build_array($1::text),
		context = jsonb_build_object('note', $1::text) WHERE id = $2`, marker, taskID)
	f.h.Exec(`UPDATE task_runs SET task_snapshot = jsonb_build_object('instructions', $1::text),
		result = jsonb_build_object('summary', $1::text) WHERE id = $2`, marker, runID)
	f.h.Exec(`UPDATE run_git_results SET checks = jsonb_build_array(jsonb_build_object('name', $1::text))
		WHERE run_id = $2`, marker, runID)
	f.h.Exec(`INSERT INTO artifacts
		(run_id, project_id, name, media_type, size, sha256, state, storage_path)
		VALUES ($1, $2, $3, 'text/plain', 1, 'checksum', 'staged', $4)`,
		runID, fixtureProject, "artifact-"+marker, "/tmp/"+marker)

	engine := reconcile.New(f.h.Pool, reconcile.Options{
		Schema: "public", BatchSize: 10, Logger: logger,
	})
	if _, err := engine.Poll(context.Background()); err != nil {
		t.Fatalf("Poll(): %v", err)
	}

	deliveries := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	if deliveries.Status != http.StatusOK {
		t.Fatalf("GET deliveries = %d: %s", deliveries.Status, deliveries.Body)
	}
	var deliveryPage deliveryListPayload
	decodeJSON(t, deliveries, &deliveryPage)
	if len(deliveryPage.Deliveries) != 1 {
		t.Fatalf("deliveries = %d, want 1", len(deliveryPage.Deliveries))
	}
	tasks := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, token, "")
	if tasks.Status != http.StatusOK {
		t.Fatalf("GET tasks = %d: %s", tasks.Status, tasks.Body)
	}
	event := loadEvent(t, f.h, taskID)
	claim := claimByEvent(t, server, token, "acc013-claim", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if claim.Status != http.StatusOK {
		t.Fatalf("claim = %d: %s", claim.Status, claim.Body)
	}
	ack := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+deliveryPage.Deliveries[0].DeliveryID+"/ack", token,
		`{"request_key":"acc013-ack"}`)
	if ack.Status != http.StatusOK {
		t.Fatalf("ack = %d: %s", ack.Status, ack.Body)
	}
	for name, payload := range map[string][]byte{
		"deliveries response": deliveries.Body,
		"tasks response":      tasks.Body,
		"claim response":      claim.Body,
		"ack response":        ack.Body,
	} {
		if bytes.Contains(payload, []byte(marker)) {
			t.Fatalf("%s contains the secret marker: %s", name, payload)
		}
		if bytes.Contains(payload, []byte(token)) {
			t.Fatalf("%s contains the raw bearer token", name)
		}
		for _, key := range []string{
			`"instructions"`, `"acceptance_criteria"`, `"context"`, `"task_snapshot"`, `"checks"`,
		} {
			if bytes.Contains(payload, []byte(key)) {
				t.Fatalf("%s exposes the sensitive field %s", name, key)
			}
		}
	}

	// The observer event payload is restricted to EVT-001 fields.
	var payloadText string
	if err := f.h.Pool.QueryRow(context.Background(),
		`SELECT payload::text FROM observer.observer_events`).Scan(&payloadText); err != nil {
		t.Fatalf("read event payload: %v", err)
	}
	if strings.Contains(payloadText, marker) {
		t.Fatalf("observer event payload contains the secret marker: %s", payloadText)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(payloadText), &payload); err != nil {
		t.Fatalf("decode event payload: %v", err)
	}
	allowedKeys := map[string]bool{
		"event_id": true, "event_key": true, "event_type": true,
		"project_id": true, "project_name": true, "task_id": true,
		"task_title": true, "status": true, "run_task_revision": true,
		"run_id": true, "attempt": true, "source_cursor": true,
		"base_commit": true, "head_commit": true, "result_ref": true,
		"created_at": true, "task_updated_at": true,
	}
	for key := range payload {
		if !allowedKeys[key] {
			t.Fatalf("event payload contains unexpected field %q", key)
		}
	}

	for _, table := range []string{
		"observer.observer_events",
		"observer.observer_deliveries",
		"observer.observer_snapshot_items",
		"observer.observer_audit",
		"observer.observer_dispatch_claims",
		"observer.observer_idempotency",
	} {
		var dump string
		query := `SELECT coalesce(string_agg(row_to_json(t)::text, ' '), '') FROM ` + table + ` AS t`
		if err := f.h.Pool.QueryRow(context.Background(), query).Scan(&dump); err != nil {
			t.Fatalf("dump %s: %v", table, err)
		}
		if strings.Contains(dump, marker) {
			t.Fatalf("%s contains the secret marker", table)
		}
	}

	if logs.Len() == 0 {
		t.Fatal("expected log output")
	}
	logText := logs.String()
	for _, operation := range []string{
		"observer admin operation",
		"observer: skip a task state with no canonical event",
		"observer api claim",
		"observer api ack",
	} {
		if !strings.Contains(logText, operation) {
			t.Fatalf("captured logs do not contain %q: %s", operation, logText)
		}
	}
	if strings.Contains(logText, marker) {
		t.Fatalf("logs contain the secret marker: %s", logText)
	}
	if strings.Contains(logText, token) {
		t.Fatalf("logs contain the raw bearer token: %s", logText)
	}
}

// TestAcceptanceACC020SupersedeNewRunAndFingerprintReuse verifies
// ACC-OBS-020: changes_requested and a new Run supersede the old review_ready,
// the new Run gets a new event_key, the old claim is rejected, and returning
// to the same fingerprint (EVT-004) creates no new event.
func TestAcceptanceACC020SupersedeNewRunAndFingerprintReuse(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startDispatchAPI(t, f, 30*time.Minute)
	consumer, token := newAPIConsumer(t, store, "acc020", uuid.MustParse(fixtureProject))

	const taskID = "ff000000-0000-4000-8000-000000000001"
	const run1 = "ff000000-0000-4000-8000-000000000002"
	const run2 = "ff000000-0000-4000-8000-000000000003"
	base := time.Date(2026, 12, 11, 16, 0, 0, 0, time.UTC)
	seedReviewState(f, t, taskID, run1, fixtureProject, fixtureHeadA, base)
	pollOnce(f, t)
	oldEvent := loadEvent(t, f.h, taskID)
	oldDelivery := deliveryFor(t, f.h, consumer.ID, oldEvent.EventID)

	// changes_requested moves the task to ready and supersedes the old event.
	f.h.SetTaskStatus(taskID, "ready", base.Add(time.Minute))
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run1, Type: "task.reviewed",
		Data: map[string]any{"status": "ready"}, CreatedAt: base.Add(time.Minute),
	})
	pollOnce(f, t)
	if eventSupersededAt(t, f.h, oldEvent.EventID) == nil {
		t.Fatal("old review_ready event was not superseded by changes_requested")
	}
	if _, _, at := deliveryState(t, f.h, oldDelivery); at == nil {
		t.Fatal("old review_ready delivery was not superseded by changes_requested")
	}

	// A new Run returns the task to review with a new fingerprint.
	f.seedRunWithGit(t, run2, taskID, 2, 9, fixtureHeadB)
	f.h.Exec(`UPDATE tasks SET status = 'review', revision = 10, updated_at = $2 WHERE id = $1`,
		taskID, base.Add(2*time.Minute))
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run2, Type: "task.reviewed",
		Data: map[string]any{"status": "review"}, CreatedAt: base.Add(2 * time.Minute),
	})
	pollOnce(f, t)

	var newEventID, newEventKey, newRunID string
	if err := f.h.Pool.QueryRow(context.Background(), `
		SELECT event_id::text, event_key, run_id::text
		FROM observer.observer_events WHERE task_id = $1 AND superseded_at IS NULL`, taskID).
		Scan(&newEventID, &newEventKey, &newRunID); err != nil {
		t.Fatalf("load new event: %v", err)
	}
	if newRunID != run2 || newEventKey == oldEvent.EventKey {
		t.Fatalf("new event = %s/%s, want run %s with a new key", newRunID, newEventKey, run2)
	}
	newDelivery := deliveryFor(t, f.h, consumer.ID, newEventID)
	if _, _, at := deliveryState(t, f.h, newDelivery); at != nil {
		t.Fatal("new review_ready delivery was superseded")
	}

	// The old event/delivery cannot be claimed; the old delivery may still be
	// acked for inbox cleanup.
	oldClaim := claimByDelivery(t, server, token, "acc020-old-claim",
		oldDelivery, fullExpected(run1, fixtureHeadA))
	requireError(t, oldClaim, http.StatusConflict, "task_not_reviewable")
	if claims := claimCount(t, f.h, oldEvent.EventID); claims != 0 {
		t.Fatalf("old review_ready created %d claims", claims)
	}
	cleanupAck := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+oldDelivery+"/ack", token, `{"request_key":"acc020-old-ack"}`)
	if cleanupAck.Status != http.StatusOK {
		t.Fatalf("ack of a superseded delivery = %d: %s", cleanupAck.Status, cleanupAck.Body)
	}

	// The new event is claimable with the new expected result.
	newExpected := &expectedPayload{
		RunTaskRevision: 9,
		RunID:           run2,
		BaseCommit:      fixtureBase,
		HeadCommit:      fixtureHeadB,
		ResultRef:       "refs/heads/taskmesh/" + run2,
	}
	newClaim := claimByDelivery(t, server, token, "acc020-new-claim",
		newDelivery, newExpected)
	if newClaim.Status != http.StatusOK {
		t.Fatalf("claim of the new event = %d: %s", newClaim.Status, newClaim.Body)
	}
	var claimed claimResponse
	decodeJSON(t, newClaim, &claimed)
	if claimed.RunID != run2 || claimed.RunTaskRevision != 9 || claimed.HeadCommit != fixtureHeadB {
		t.Fatalf("new claim = %+v", claimed)
	}
	complete := apiRequest(t, server, http.MethodPost, dispatchPath(claimed.ClaimID, "complete"), token,
		`{"request_key":"acc020-complete","claim_token":1}`)
	if complete.Status != http.StatusOK {
		t.Fatalf("complete = %d: %s", complete.Status, complete.Body)
	}

	// Returning to the same fingerprint (same Run/head/status) does not create
	// a new event or delivery (EVT-004).
	f.h.SetTaskStatus(taskID, "ready", base.Add(3*time.Minute))
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run2, Type: "task.reviewed",
		Data: map[string]any{"status": "ready"}, CreatedAt: base.Add(3 * time.Minute),
	})
	pollOnce(f, t)
	if eventSupersededAt(t, f.h, newEventID) == nil {
		t.Fatal("new review_ready was not superseded after returning to ready")
	}
	if _, _, at := deliveryState(t, f.h, newDelivery); at == nil {
		t.Fatal("new delivery was not superseded after returning to ready")
	}
	eventsBefore := f.h.CountRows("observer.observer_events")
	deliveriesBefore := f.h.CountRows("observer.observer_deliveries")

	f.h.SetTaskStatus(taskID, "review", base.Add(4*time.Minute))
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: run2, Type: "task.reviewed",
		Data: map[string]any{"status": "review"}, CreatedAt: base.Add(4 * time.Minute),
	})
	pollOnce(f, t)
	if got := f.h.CountRows("observer.observer_events"); got != eventsBefore {
		t.Fatalf("returning to the same fingerprint created events: %d -> %d", eventsBefore, got)
	}
	if got := f.h.CountRows("observer.observer_deliveries"); got != deliveriesBefore {
		t.Fatalf("returning to the same fingerprint created deliveries: %d -> %d", deliveriesBefore, got)
	}
	if at := eventSupersededAt(t, f.h, newEventID); at == nil {
		t.Fatal("reappearing fingerprint resurrected the superseded event")
	}
}

// TestAcceptanceACC023TokenLifecycleAndAdminBoundary covers the server part of
// ACC-OBS-023 and the token part of ACC-OBS-021: the admin CLI prints the
// token exactly once, rotation invalidates the old token, revocation forbids
// access immediately, and a consumer token grants no admin access.
func TestAcceptanceACC023TokenLifecycleAndAdminBoundary(t *testing.T) {
	f := newObserverFixture(t)
	project := fixtureProject
	binary := buildObserverBinary(t)

	secret := strings.Repeat("s", 32)
	dsn := runtimeRoleTestDSN(t, f.h)
	env := acceptanceCLIEnv(dsn, secret)

	// JSON bootstrap output contains the token once.
	stdout, stderr := runAcceptanceCLI(t, binary, env,
		"admin", "bootstrap", "--name", "acc023-json", "--project", project,
		"--subscription", project+":review_ready,failed", "--json")
	if got := strings.Count(stdout, observerauth.TokenScheme); got != 1 {
		t.Fatalf("JSON bootstrap token occurrences = %d, want 1:\n%s", got, stdout)
	}
	var bootJSON struct {
		Command    string `json:"command"`
		ConsumerID string `json:"consumer_id"`
		Token      string `json:"token"`
	}
	if err := json.Unmarshal([]byte(stdout), &bootJSON); err != nil {
		t.Fatalf("decode JSON bootstrap output %q: %v", stdout, err)
	}
	if bootJSON.Command != "bootstrap" || bootJSON.ConsumerID == "" ||
		!strings.HasPrefix(bootJSON.Token, observerauth.TokenScheme) {
		t.Fatalf("JSON bootstrap output = %+v", bootJSON)
	}
	if strings.Contains(stderr, bootJSON.Token) || strings.Contains(stderr, observerauth.TokenScheme) {
		t.Fatalf("bootstrap stderr contains the token: %s", stderr)
	}

	// Plain bootstrap output also contains the token once.
	plainOut, _ := runAcceptanceCLI(t, binary, env,
		"admin", "bootstrap", "--name", "acc023-plain", "--project", project)
	if got := strings.Count(plainOut, observerauth.TokenScheme); got != 1 {
		t.Fatalf("plain bootstrap token occurrences = %d, want 1:\n%s", got, plainOut)
	}
	plainToken := regexp.MustCompile(`obs_[A-Za-z0-9_-]+`).FindString(plainOut)
	if plainToken == "" {
		t.Fatalf("plain bootstrap output has no token:\n%s", plainOut)
	}

	// Rotation invalidates the previous token and returns the new one once.
	rotateOut, _ := runAcceptanceCLI(t, binary, env,
		"admin", "rotate-token", "--consumer-id", bootJSON.ConsumerID, "--json")
	if got := strings.Count(rotateOut, observerauth.TokenScheme); got != 1 {
		t.Fatalf("rotate JSON token occurrences = %d, want 1:\n%s", got, rotateOut)
	}
	var rotateJSON struct {
		Command string `json:"command"`
		Token   string `json:"token"`
	}
	if err := json.Unmarshal([]byte(rotateOut), &rotateJSON); err != nil {
		t.Fatalf("decode rotate output %q: %v", rotateOut, err)
	}
	if rotateJSON.Command != "rotate-token" || rotateJSON.Token == "" ||
		rotateJSON.Token == bootJSON.Token {
		t.Fatalf("rotate output = %+v", rotateJSON)
	}

	apiServer, apiStore := startAPI(t, f, nil)
	// The old token is invalid (401) and the rotated token works.
	oldAccess := apiRequest(t, apiServer, http.MethodGet, httpapi.DeliveriesPath, bootJSON.Token, "")
	if oldAccess.Status != http.StatusUnauthorized {
		t.Fatalf("old token after rotation = %d: %s", oldAccess.Status, oldAccess.Body)
	}
	newAccess := apiRequest(t, apiServer, http.MethodGet, httpapi.DeliveriesPath, rotateJSON.Token, "")
	if newAccess.Status != http.StatusOK {
		t.Fatalf("rotated token GET deliveries = %d: %s", newAccess.Status, newAccess.Body)
	}

	// A consumer token cannot call admin operations; those paths do not exist
	// on the public handler, and the public listener never exposes metrics or
	// readiness.
	service := startAcceptanceService(t, dsn, time.Hour)
	serviceServer := &httptest.Server{URL: service.publicURL}
	for _, probe := range []struct {
		method string
		path   string
		body   string
	}{
		{http.MethodPost, "/v1/observer/admin/bootstrap", `{}`},
		{http.MethodPost, "/v1/observer/admin/revoke", `{}`},
		{http.MethodGet, httpapi.MetricsPath, ""},
		{http.MethodGet, httpapi.ReadyPath, ""},
	} {
		result := apiRequest(t, serviceServer, probe.method, probe.path, rotateJSON.Token, probe.body)
		if result.Status != http.StatusNotFound {
			t.Fatalf("consumer token %s %s = %d: %s, want 404",
				probe.method, probe.path, result.Status, result.Body)
		}
	}
	adminProbe := apiRequest(t, &httptest.Server{URL: service.adminURL},
		http.MethodPost, "/v1/observer/admin/bootstrap", rotateJSON.Token, `{}`)
	if adminProbe.Status != http.StatusNotFound {
		t.Fatalf("admin listener bootstrap = %d: %s, want 404", adminProbe.Status, adminProbe.Body)
	}

	// Revoke immediately forbids the current token.
	revokeOut, _ := runAcceptanceCLI(t, binary, env,
		"admin", "revoke", "--consumer-id", bootJSON.ConsumerID, "--json")
	if got := strings.Count(revokeOut, observerauth.TokenScheme); got != 0 {
		t.Fatalf("revoke output contains a token:\n%s", revokeOut)
	}
	if _, err := apiStore.Authenticate(context.Background(), rotateJSON.Token); !errors.Is(err, observerauth.ErrRevoked) {
		t.Fatalf("authenticate revoked token = %v, want ErrRevoked", err)
	}
	revokedAccess := apiRequest(t, apiServer, http.MethodGet, httpapi.DeliveriesPath, rotateJSON.Token, "")
	if revokedAccess.Status != http.StatusForbidden || errorCode(t, revokedAccess) != "forbidden" {
		t.Fatalf("revoked token access = %d: %s", revokedAccess.Status, revokedAccess.Body)
	}
}

func buildObserverBinary(t *testing.T) string {
	t.Helper()

	root, err := filepath.Abs("../..")
	if err != nil {
		t.Fatalf("resolve the repository root: %v", err)
	}
	binary := filepath.Join(t.TempDir(), "taskmesh-observer")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "go", "build", "-o", binary, "./cmd/taskmesh-observer")
	cmd.Dir = root
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("build taskmesh-observer: %v: %s", err, stderr.String())
	}
	return binary
}

func acceptanceCLIEnv(dsn, secret string) []string {
	env := make([]string, 0, len(os.Environ())+2)
	for _, entry := range os.Environ() {
		if strings.HasPrefix(entry, "TASKMESH_OBSERVER_") {
			continue
		}
		env = append(env, entry)
	}
	env = append(env,
		"TASKMESH_OBSERVER_DATABASE_DSN="+dsn,
		"TASKMESH_OBSERVER_ADMIN_SECRET="+secret)
	return env
}

func runAcceptanceCLI(t *testing.T, binary string, env []string, args ...string) (string, string) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, args...)
	cmd.Env = env
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		t.Fatalf("%s %v: %v: %s", binary, args, err, stderr.String())
	}
	return stdout.String(), stderr.String()
}

// TestAcceptanceACC025CursorTypeIsolation verifies ACC-OBS-025: the three
// cursor types are not interchangeable, and a snapshot cursor of another
// consumer is invalid_request.
func TestAcceptanceACC025CursorTypeIsolation(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "acc025-a", uuid.MustParse(fixtureProject))
	_, otherToken := newAPIConsumer(t, store, "acc025-b", uuid.MustParse(fixtureProject))

	base := time.Date(2026, 12, 12, 9, 0, 0, 0, time.UTC)
	for i := 0; i < 2; i++ {
		taskID := uuid.NewString()
		runID := uuid.NewString()
		head := strings.Repeat("c", 39) + fmt.Sprintf("%x", i)
		seedReviewState(f, t, taskID, runID, fixtureProject, head, base.Add(time.Duration(i)*time.Second))
	}
	pollOnce(f, t)

	tasksPage := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?limit=1", token, "")
	var snapshot snapshotPayload
	decodeJSON(t, tasksPage, &snapshot)
	if snapshot.NextSnapshotCursor == nil {
		t.Fatalf("GET tasks did not return a snapshot cursor: %s", tasksPage.Body)
	}
	snapshotCursor := *snapshot.NextSnapshotCursor

	deliveriesPage := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, token, "")
	var deliveryList deliveryListPayload
	decodeJSON(t, deliveriesPage, &deliveryList)
	if len(deliveryList.Deliveries) == 0 {
		t.Fatalf("GET deliveries returned no deliveries: %s", deliveriesPage.Body)
	}
	deliveryCursor := deliveryList.Deliveries[0].DeliveryCursor
	var rawDeliveries struct {
		Deliveries []struct {
			Event struct {
				EventCursor string `json:"event_cursor"`
			} `json:"event"`
		} `json:"deliveries"`
	}
	decodeJSON(t, deliveriesPage, &rawDeliveries)
	eventCursor := rawDeliveries.Deliveries[0].Event.EventCursor
	if eventCursor == "" {
		t.Fatalf("delivery event has no event_cursor: %s", deliveriesPage.Body)
	}

	cases := []struct {
		name string
		path string
	}{
		{"deliveries with snapshot_cursor parameter",
			httpapi.DeliveriesPath + "?snapshot_cursor=" + url.QueryEscape(snapshotCursor)},
		{"deliveries after snapshot_cursor",
			httpapi.DeliveriesPath + "?after=" + url.QueryEscape(snapshotCursor)},
		{"deliveries after event_cursor",
			httpapi.DeliveriesPath + "?after=" + url.QueryEscape(eventCursor)},
		{"tasks with delivery_cursor parameter",
			httpapi.TasksPath + "?delivery_cursor=" + url.QueryEscape(deliveryCursor)},
		{"tasks snapshot_cursor is delivery_cursor",
			httpapi.TasksPath + "?limit=1&snapshot_cursor=" + url.QueryEscape(deliveryCursor)},
		{"tasks snapshot_cursor is event_cursor",
			httpapi.TasksPath + "?limit=1&snapshot_cursor=" + url.QueryEscape(eventCursor)},
		{"tasks with malformed snapshot_cursor",
			httpapi.TasksPath + "?limit=1&snapshot_cursor=not-a-cursor"},
		{"deliveries with malformed after",
			httpapi.DeliveriesPath + "?after=not-a-cursor"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := apiRequest(t, server, http.MethodGet, tc.path, token, "")
			if result.Status != http.StatusBadRequest {
				t.Fatalf("status = %d: %s", result.Status, result.Body)
			}
			if code := errorCode(t, result); code != "invalid_request" {
				t.Fatalf("code = %q: %s", code, result.Body)
			}
		})
	}

	// A snapshot cursor of another consumer is rejected even with the same
	// filter.
	foreignCursor := apiRequest(t, server, http.MethodGet,
		httpapi.TasksPath+"?limit=1&snapshot_cursor="+url.QueryEscape(snapshotCursor), otherToken, "")
	if foreignCursor.Status != http.StatusBadRequest ||
		errorCode(t, foreignCursor) != "invalid_request" {
		t.Fatalf("foreign snapshot cursor = %d: %s", foreignCursor.Status, foreignCursor.Body)
	}
}

// TestAcceptanceACC027ReviewedProvenance verifies the missing part of
// ACC-OBS-027: task.reviewed with resulting_status review vs done (approve)
// produces different provenance, and event_id is derived from event_key.
func TestAcceptanceACC027ReviewedProvenance(t *testing.T) {
	f := newObserverFixture(t)
	ctx := context.Background()

	const consumerID = "cns_acc027"
	f.h.SeedConsumer(testkit.ConsumerSeed{ID: consumerID, ProjectAllowlist: []string{fixtureProject}})
	f.h.SeedSubscription(testkit.SubscriptionSeed{
		ConsumerID: consumerID, ProjectID: fixtureProject, EventTypes: []string{"done"},
	})

	const taskID = "f0000000-0000-4000-8000-000000000001"
	const runReview = "f0000000-0000-4000-8000-000000000002"
	const runApprove = "f0000000-0000-4000-8000-000000000003"
	base := time.Date(2026, 12, 12, 10, 0, 0, 0, time.UTC)

	f.h.SeedTask(testkit.TaskSeed{
		ID: taskID, ProjectID: fixtureProject, Status: "done", ReviewPolicy: "required",
		UpdatedAt: base.Add(time.Minute),
	})
	f.seedRunWithGit(t, runApprove, taskID, 2, 9, fixtureHeadB)
	f.seedRunWithGit(t, runReview, taskID, 1, 7, fixtureHeadA)
	// The approve record (done) is older; a later task.reviewed record has
	// resulting_status = review and must not become the provenance of done.
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runApprove, Type: "task.reviewed",
		Data: map[string]any{"status": "done"}, CreatedAt: base,
	})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: taskID, RunID: runReview, Type: "task.reviewed",
		Data: map[string]any{"status": "review"}, CreatedAt: base.Add(time.Second),
	})

	var statuses []string
	rows, err := f.h.Pool.Query(ctx, `
		SELECT resulting_status FROM observer_event_metadata
		WHERE task_id = $1 ORDER BY source_cursor`, taskID)
	if err != nil {
		t.Fatalf("read resulting_status: %v", err)
	}
	for rows.Next() {
		var status *string
		if err := rows.Scan(&status); err != nil {
			rows.Close()
			t.Fatalf("scan resulting_status: %v", err)
		}
		value := "NULL"
		if status != nil {
			value = *status
		}
		statuses = append(statuses, value)
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate resulting_status: %v", err)
	}
	if strings.Join(statuses, ",") != "done,review" {
		t.Fatalf("resulting_status = %v, want [done review]", statuses)
	}

	// A second task in review uses the canonical reviewed run for
	// review_ready even when a later task.reviewed record has an approve/done
	// resulting_status. This contrasts review vs done provenance explicitly.
	const reviewTaskID = "f0000000-0000-4000-8000-000000000004"
	const reviewRun = "f0000000-0000-4000-8000-000000000005"
	const doneRecordRun = "f0000000-0000-4000-8000-000000000006"
	f.h.SeedTask(testkit.TaskSeed{
		ID: reviewTaskID, ProjectID: fixtureProject, Status: "review", ReviewPolicy: "required",
		UpdatedAt: base.Add(2 * time.Minute),
	})
	f.seedRunWithGit(t, reviewRun, reviewTaskID, 2, 5, fixtureHeadA)
	f.seedRunWithGit(t, doneRecordRun, reviewTaskID, 1, 3, fixtureHeadB)
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: reviewTaskID, RunID: reviewRun, Type: "task.reviewed",
		Data: map[string]any{"status": "review"}, CreatedAt: base.Add(time.Second),
	})
	f.h.SeedEvent(testkit.EventSeed{
		TaskID: reviewTaskID, RunID: doneRecordRun, Type: "task.reviewed",
		Data: map[string]any{"status": "done"}, CreatedAt: base.Add(2 * time.Second),
	})

	engine := reconcile.New(f.h.Pool, reconcile.Options{Schema: "public", BatchSize: 10})
	if _, err := engine.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile(): %v", err)
	}

	event := loadEvent(t, f.h, taskID)
	wantKey := taskID + "|" + runApprove + "|done|" + fixtureHeadB + "|9"
	if event.EventKey != wantKey {
		t.Fatalf("done event_key = %q, want %q", event.EventKey, wantKey)
	}
	if event.RunID == nil || *event.RunID != runApprove {
		t.Fatalf("done provenance run_id = %v, want approve run %s", event.RunID, runApprove)
	}
	if event.RunTaskRevision == nil || *event.RunTaskRevision != 9 {
		t.Fatalf("done run_task_revision = %v, want 9", event.RunTaskRevision)
	}
	if event.HeadCommit == nil || *event.HeadCommit != fixtureHeadB {
		t.Fatalf("done head_commit = %v, want %s", event.HeadCommit, fixtureHeadB)
	}
	wantID := uuid.NewSHA1(events.Namespace, []byte(wantKey))
	if event.EventID != wantID.String() {
		t.Fatalf("event_id = %s, want UUIDv5 of event_key %s", event.EventID, wantID)
	}

	reviewEvent := loadEvent(t, f.h, reviewTaskID)
	wantReviewKey := reviewTaskID + "|" + reviewRun + "|review|" + fixtureHeadA + "|5"
	if reviewEvent.EventType != "review_ready" || reviewEvent.EventKey != wantReviewKey {
		t.Fatalf("review event = %s/%q, want review_ready/%q",
			reviewEvent.EventType, reviewEvent.EventKey, wantReviewKey)
	}
	if reviewEvent.RunID == nil || *reviewEvent.RunID != reviewRun {
		t.Fatalf("review provenance run_id = %v, want canonical run %s", reviewEvent.RunID, reviewRun)
	}
	if reviewEvent.HeadCommit == nil || *reviewEvent.HeadCommit != fixtureHeadA {
		t.Fatalf("review head_commit = %v, want %s", reviewEvent.HeadCommit, fixtureHeadA)
	}
	var reviewStatuses []string
	reviewRows, err := f.h.Pool.Query(ctx, `
		SELECT resulting_status FROM observer_event_metadata
		WHERE task_id = $1 ORDER BY source_cursor`, reviewTaskID)
	if err != nil {
		t.Fatalf("read review resulting_status: %v", err)
	}
	for reviewRows.Next() {
		var status *string
		if err := reviewRows.Scan(&status); err != nil {
			reviewRows.Close()
			t.Fatalf("scan review resulting_status: %v", err)
		}
		if status != nil {
			reviewStatuses = append(reviewStatuses, *status)
		}
	}
	reviewRows.Close()
	if err := reviewRows.Err(); err != nil {
		t.Fatalf("iterate review resulting_status: %v", err)
	}
	if strings.Join(reviewStatuses, ",") != "review,done" {
		t.Fatalf("review resulting_status = %v, want [review done]", reviewStatuses)
	}
}

// TestAcceptanceACC029DeliveryPagination100 verifies ACC-OBS-029 on a real
// database: 100 pending deliveries yield two complete pages at limit=50,
// including after part of them moved to delivered, with strict cursor
// validation and latest-state reads.
func TestAcceptanceACC029DeliveryPagination100(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	_, token := newAPIConsumer(t, store, "acc029", uuid.MustParse(fixtureProject))

	base := time.Date(2026, 12, 12, 11, 0, 0, 0, time.UTC)
	for i := 0; i < 100; i++ {
		taskID := uuid.NewString()
		runID := uuid.NewString()
		head := fmt.Sprintf("%040x", i+1)
		seedReviewState(f, t, taskID, runID, fixtureProject, head,
			base.Add(time.Duration(i)*time.Second))
	}
	pollOnce(f, t)
	if got := f.h.CountRows("observer.observer_deliveries"); got != 100 {
		t.Fatalf("deliveries after poll = %d, want 100", got)
	}

	first := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath+"?limit=50", token, "")
	if first.Status != http.StatusOK {
		t.Fatalf("first page = %d: %s", first.Status, first.Body)
	}
	var page1 deliveryListPayload
	decodeJSON(t, first, &page1)
	if len(page1.Deliveries) != 50 || page1.NextDeliveryCursor == nil {
		t.Fatalf("first page = %d deliveries, next = %v", len(page1.Deliveries), page1.NextDeliveryCursor)
	}
	for _, delivery := range page1.Deliveries {
		if delivery.Status != "delivered" {
			t.Fatalf("first page delivery status = %q, want delivered", delivery.Status)
		}
	}

	// The first 50 are now delivered; the second page must still return the
	// remaining 50 pending deliveries without gaps.
	second := apiRequest(t, server, http.MethodGet,
		httpapi.DeliveriesPath+"?limit=50&after="+url.QueryEscape(*page1.NextDeliveryCursor), token, "")
	if second.Status != http.StatusOK {
		t.Fatalf("second page = %d: %s", second.Status, second.Body)
	}
	var page2 deliveryListPayload
	decodeJSON(t, second, &page2)
	if len(page2.Deliveries) != 50 || page2.NextDeliveryCursor != nil {
		t.Fatalf("second page = %d deliveries, next = %v",
			len(page2.Deliveries), page2.NextDeliveryCursor)
	}

	seen := map[string]bool{}
	for _, delivery := range append(page1.Deliveries, page2.Deliveries...) {
		if seen[delivery.DeliveryID] {
			t.Fatalf("delivery %s was returned twice", delivery.DeliveryID)
		}
		if delivery.Event.EventKey == "" {
			t.Fatal("a delivery has no event_key")
		}
		seen[delivery.DeliveryID] = true
	}
	if len(seen) != 100 {
		t.Fatalf("paged deliveries = %d, want 100", len(seen))
	}

	// Repeated GET without a cursor returns the latest state of every
	// delivery, exactly once.
	ackID := page1.Deliveries[0].DeliveryID
	ack := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+ackID+"/ack", token, `{"request_key":"acc029-ack"}`)
	if ack.Status != http.StatusOK {
		t.Fatalf("ack = %d: %s", ack.Status, ack.Body)
	}
	all := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath+"?limit=200", token, "")
	if all.Status != http.StatusOK {
		t.Fatalf("GET all deliveries = %d: %s", all.Status, all.Body)
	}
	var allPage deliveryListPayload
	decodeJSON(t, all, &allPage)
	if len(allPage.Deliveries) != 100 {
		t.Fatalf("all deliveries = %d, want 100", len(allPage.Deliveries))
	}
	states := map[string]string{}
	for _, delivery := range allPage.Deliveries {
		if _, duplicate := states[delivery.DeliveryID]; duplicate {
			t.Fatalf("repeated GET returned delivery %s twice", delivery.DeliveryID)
		}
		states[delivery.DeliveryID] = delivery.Status
	}
	if states[ackID] != "acked" {
		t.Fatalf("acked delivery state = %q, want acked", states[ackID])
	}
	for id, status := range states {
		if id == ackID {
			continue
		}
		if status != "delivered" {
			t.Fatalf("delivery %s state = %q, want delivered", id, status)
		}
	}

	// A syntactically valid cursor with a missing sequence is a valid lower
	// bound with an empty result.
	empty := apiRequest(t, server, http.MethodGet,
		httpapi.DeliveriesPath+"?after=dlv1_"+encodeSeq(t, 99999999), token, "")
	var emptyPage deliveryListPayload
	decodeJSON(t, empty, &emptyPage)
	if empty.Status != http.StatusOK || len(emptyPage.Deliveries) != 0 ||
		emptyPage.NextDeliveryCursor != nil {
		t.Fatalf("unknown sequence = %d, deliveries %d, next %v",
			empty.Status, len(emptyPage.Deliveries), emptyPage.NextDeliveryCursor)
	}

	for _, after := range []string{
		"not-a-cursor",
		"dlv1_" + encodeSeq(t, -1),
		"evt1_" + encodeSeq(t, 1),
	} {
		result := apiRequest(t, server, http.MethodGet,
			httpapi.DeliveriesPath+"?after="+url.QueryEscape(after), token, "")
		if result.Status != http.StatusBadRequest || errorCode(t, result) != "invalid_request" {
			t.Fatalf("after=%q = %d: %s, want invalid_request", after, result.Status, result.Body)
		}
	}
}
