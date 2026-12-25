//go:build integration

package observer_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"

	observerApp "github.com/taskmesh/taskmesh/internal/observer/app"
	observerauth "github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/httpapi"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

func fetchWithHeaders(t *testing.T, url string) (int, string, http.Header) {
	t.Helper()
	client := &http.Client{Timeout: 5 * time.Second}
	response, err := client.Get(url)
	if err != nil {
		t.Fatalf("GET %s: %v", url, err)
	}
	defer response.Body.Close()
	body, err := io.ReadAll(response.Body)
	if err != nil {
		t.Fatalf("read body of %s: %v", url, err)
	}
	return response.StatusCode, string(body), response.Header
}

func metricValue(t *testing.T, body, prefix string) float64 {
	t.Helper()
	for _, line := range strings.Split(body, "\n") {
		if strings.HasPrefix(line, prefix) {
			fields := strings.Fields(line)
			if len(fields) != 2 {
				t.Fatalf("metric line %q has no single value", line)
			}
			value, err := strconv.ParseFloat(fields[1], 64)
			if err != nil {
				t.Fatalf("parse value of %q: %v", line, err)
			}
			return value
		}
	}
	t.Fatalf("metric %q is missing in:\n%s", prefix, body)
	return 0
}

func waitForMetric(t *testing.T, url, prefix string, atLeast float64) string {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	var lastBody string
	for time.Now().Before(deadline) {
		status, body, _ := fetchWithHeaders(t, url)
		if status == http.StatusOK {
			lastBody = body
			for _, line := range strings.Split(body, "\n") {
				if strings.HasPrefix(line, prefix) {
					fields := strings.Fields(line)
					if len(fields) == 2 {
						if value, err := strconv.ParseFloat(fields[1], 64); err == nil && value >= atLeast {
							return body
						}
					}
				}
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("metric %q did not reach %v; last body:\n%s", prefix, atLeast, lastBody)
	return ""
}

// TestObserverAdminMetricsAndIsolation covers RET-003, RET-004 and the admin
// listener isolation on a real PostgreSQL.
func TestObserverAdminMetricsAndIsolation(t *testing.T) {
	f := newObserverFixture(t)
	project := uuid.MustParse(fixtureProject)

	store := observerauth.NewStore(f.h.Pool)
	bootstrap := func(name string) (observerauth.Consumer, string) {
		result, err := store.Bootstrap(context.Background(), observerauth.BootstrapOptions{
			DisplayName: name,
			Projects:    []uuid.UUID{project},
			Subscriptions: []observerauth.SubscriptionOptions{{
				ProjectID:  project,
				EventTypes: observerauth.DefaultEventTypes,
			}},
		})
		if err != nil {
			t.Fatalf("Bootstrap(%s): %v", name, err)
		}
		return result.Consumer, result.Token
	}
	consumerA, tokenA := bootstrap("metrics-a")
	consumerB, tokenB := bootstrap("metrics-b")

	const taskID = "a1000000-0000-4000-8000-000000000001"
	const runID = "a2000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC))

	cfg := serviceConfig(f.h.DSN)
	cfg.Poll.Interval = time.Hour
	cfg.Poll.Batch = 10
	application, err := observerApp.New(context.Background(), cfg, discardLogger())
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	if err := application.Listen(); err != nil {
		application.Close()
		t.Fatalf("Listen: %v", err)
	}
	publicAddress := application.PublicAddr()
	adminAddress := application.AdminAddr()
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
	defer stop()

	metricsURL := "http://" + adminAddress + httpapi.MetricsPath
	waitForMetric(t, metricsURL, "observer_poll_duration_seconds_count", 1)

	// The public listener never exposes readiness, metrics or the admin API.
	if status, _, _ := fetchWithHeaders(t, "http://"+publicAddress+httpapi.MetricsPath); status != http.StatusNotFound {
		t.Fatalf("public /metrics status = %d, want 404", status)
	}
	if status, _, _ := fetchWithHeaders(t, "http://"+publicAddress+httpapi.ReadyPath); status != http.StatusNotFound {
		t.Fatalf("public /readyz status = %d, want 404", status)
	}
	if status, body, _ := fetchWithHeaders(t, "http://"+adminAddress+httpapi.ReadyPath); status != http.StatusOK {
		t.Fatalf("admin /readyz = %d: %s", status, body)
	}

	// Backdate the pending delivery of consumer A and mark consumer B's
	// delivery as delivered through the public API.
	f.h.Exec(`UPDATE observer.observer_deliveries
		SET created_at = now() - interval '120 seconds'
		WHERE consumer_id = $1 AND status = 'pending'`, consumerA.ID)
	server := &httptest.Server{URL: "http://" + publicAddress}
	if result := apiRequest(t, server, http.MethodGet,
		httpapi.DeliveriesPath, tokenB, ""); result.Status != http.StatusOK {
		t.Fatalf("B GET deliveries = %d: %s", result.Status, result.Body)
	}

	status, body, headers := fetchWithHeaders(t, metricsURL)
	if status != http.StatusOK {
		t.Fatalf("admin /metrics = %d: %s", status, body)
	}
	if contentType := headers.Get("Content-Type"); !strings.HasPrefix(contentType, "text/plain; version=0.0.4") {
		t.Fatalf("metrics Content-Type = %q", contentType)
	}
	for _, want := range []string{
		"# HELP observer_pending_deliveries",
		"# TYPE observer_pending_deliveries gauge",
		"# TYPE observer_oldest_pending_age_seconds gauge",
		"# TYPE observer_event_lag_seconds gauge",
		"# TYPE observer_claim_conflicts_total counter",
		"# TYPE observer_api_errors_total counter",
		"# TYPE observer_poll_duration_seconds histogram",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body is missing %q", want)
		}
	}
	pendingLine := `observer_pending_deliveries{consumer_id="` + consumerA.ID +
		`",project_id="` + fixtureProject + `"} 1`
	if !strings.Contains(body, pendingLine) {
		t.Errorf("metrics body is missing %q:\n%s", pendingLine, body)
	}
	if strings.Contains(body, `consumer_id="`+consumerB.ID+`"`) {
		t.Errorf("delivered consumer B still has pending deliveries:\n%s", body)
	}
	if age := metricValue(t, body, "observer_oldest_pending_age_seconds "); age < 100 {
		t.Errorf("oldest pending age = %v, want >= 100", age)
	}
	if lag := metricValue(t, body, "observer_event_lag_seconds "); lag != 0 {
		t.Errorf("event lag after caught-up poll = %v, want 0", lag)
	}
	if count := metricValue(t, body, "observer_poll_duration_seconds_count "); count < 1 {
		t.Errorf("poll duration count = %v, want >= 1", count)
	}

	// A new TaskMesh audit record is not polled yet: the lag gauge reflects it.
	f.h.SeedEvent(testkit.EventSeed{
		TaskID:    taskID,
		RunID:     runID,
		Type:      "task.updated",
		Data:      map[string]any{"status": "review"},
		CreatedAt: time.Now().UTC().Add(-30 * time.Second),
	})
	_, body, _ = fetchWithHeaders(t, metricsURL)
	if lag := metricValue(t, body, "observer_event_lag_seconds "); lag < 20 || lag > 120 {
		t.Errorf("event lag after new audit record = %v, want about 30", lag)
	}

	// API error counters by code.
	if result := apiRequest(t, server, http.MethodGet, httpapi.TasksPath+"?limit=abc", tokenA, ""); result.Status != http.StatusBadRequest {
		t.Fatalf("invalid tasks query = %d: %s", result.Status, result.Body)
	}
	if result := apiRequest(t, server, http.MethodGet, httpapi.TasksPath, "", ""); result.Status != http.StatusUnauthorized {
		t.Fatalf("unauthenticated tasks = %d: %s", result.Status, result.Body)
	}

	// A claim conflict: consumer A claims the result, consumer B gets
	// already_claimed, and both counters grow.
	event := loadEvent(t, f.h, taskID)
	deliveryA := deliveryFor(t, f.h, consumerA.ID, event.EventID)
	first := claimByDelivery(t, server, tokenA, "metrics-claim-a", deliveryA,
		fullExpected(runID, fixtureHeadA))
	if first.Status != http.StatusOK {
		t.Fatalf("claim A = %d: %s", first.Status, first.Body)
	}
	conflict := claimByEvent(t, server, tokenB, "metrics-claim-b", event.EventID,
		fullExpected(runID, fixtureHeadA))
	if conflict.Status != http.StatusConflict {
		t.Fatalf("claim B = %d: %s", conflict.Status, conflict.Body)
	}

	_, body, _ = fetchWithHeaders(t, metricsURL)
	for _, want := range []string{
		"observer_claim_conflicts_total 1",
		`observer_api_errors_total{code="already_claimed"} 1`,
		`observer_api_errors_total{code="invalid_request"} 1`,
		`observer_api_errors_total{code="unauthorized"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("metrics body is missing %q:\n%s", want, body)
		}
	}

	stop()
}
