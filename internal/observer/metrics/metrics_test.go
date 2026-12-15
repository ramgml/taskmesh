package metrics

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestWriteExpositionIncludesAllMetrics(t *testing.T) {
	m := New(nil, "public", time.Second)
	m.RecordAPIError("invalid_request")
	m.RecordAPIError("invalid_request")
	m.RecordClaimConflict()
	m.ObservePollDuration(20 * time.Millisecond)

	var buffer bytes.Buffer
	m.write(&buffer, GaugeValues{
		Pending: []PendingDelivery{{
			ConsumerID: "cns_a\"b\r",
			ProjectID:  "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
			Count:      3,
		}},
		OldestPending:   42.5,
		EventLagSeconds: 7,
	})
	output := buffer.String()

	required := []string{
		"# TYPE observer_pending_deliveries gauge",
		"# TYPE observer_oldest_pending_age_seconds gauge",
		"# TYPE observer_event_lag_seconds gauge",
		"# TYPE observer_claim_conflicts_total counter",
		"# TYPE observer_api_errors_total counter",
		"# TYPE observer_poll_duration_seconds histogram",
		`observer_pending_deliveries{consumer_id="cns_a\"b ",project_id="aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"} 3`,
		"observer_oldest_pending_age_seconds 42.5",
		"observer_event_lag_seconds 7",
		"observer_claim_conflicts_total 1",
		`observer_api_errors_total{code="invalid_request"} 2`,
		"observer_poll_duration_seconds_sum 0.02",
		"observer_poll_duration_seconds_count 1",
		"observer_poll_duration_seconds_bucket{le=\"+Inf\"} 1",
	}
	for _, want := range required {
		if !strings.Contains(output, want) {
			t.Errorf("exposition is missing %q\n%s", want, output)
		}
	}
	if strings.ContainsRune(output, '\r') {
		t.Errorf("exposition contains a raw carriage return byte:\n%q", output)
	}
	for _, line := range strings.Split(output, "\n") {
		if strings.HasPrefix(line, "observer_") && !strings.Contains(line, " ") {
			t.Errorf("metric line has no value: %q", line)
		}
	}
}

func TestEscapeLabel(t *testing.T) {
	cases := []struct {
		input string
		want  string
	}{
		{"a\rb", "a b"},
		{"a\\rb", `a\\rb`},
		{"a\"b", `a\"b`},
		{"a\nb", `a\nb`},
		{"a\\b", `a\\b`},
	}
	for _, tc := range cases {
		if got := escapeLabel(tc.input); got != tc.want {
			t.Errorf("escapeLabel(%q) = %q, want %q", tc.input, got, tc.want)
		}
	}

	m := New(nil, "public", time.Second)
	var buffer bytes.Buffer
	m.write(&buffer, GaugeValues{Pending: []PendingDelivery{{
		ConsumerID: "literal\\r",
		ProjectID:  "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa",
		Count:      1,
	}}})
	output := buffer.String()
	if !strings.Contains(output, `consumer_id="literal\\r"`) {
		t.Fatalf("literal backslash-r label is broken:\n%s", output)
	}
	if strings.ContainsRune(output, '\r') {
		t.Fatalf("output contains a raw carriage return:\n%q", output)
	}
}

func TestCountersAreConcurrencySafe(t *testing.T) {
	m := New(nil, "public", time.Second)
	var wg sync.WaitGroup
	for range 50 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 20 {
				m.RecordAPIError("invalid_request")
				m.RecordClaimConflict()
				m.ObservePollDuration(time.Millisecond)
			}
		}()
	}
	wg.Wait()

	var buffer bytes.Buffer
	m.write(&buffer, GaugeValues{})
	output := buffer.String()
	if !strings.Contains(output, "observer_claim_conflicts_total 1000") {
		t.Fatalf("claim conflicts are not 1000:\n%s", output)
	}
	if !strings.Contains(output, `observer_api_errors_total{code="invalid_request"} 1000`) {
		t.Fatalf("api errors are not 1000:\n%s", output)
	}
	if !strings.Contains(output, "observer_poll_duration_seconds_count 1000") {
		t.Fatalf("poll count is not 1000:\n%s", output)
	}
}

func TestHandlerFailsClosedWithoutDatabase(t *testing.T) {
	m := New(nil, "public", time.Second)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, Path, nil)
	m.Handler().ServeHTTP(recorder, request)

	if recorder.Code != http.StatusServiceUnavailable {
		t.Fatalf("status = %d, want 503", recorder.Code)
	}
	body := recorder.Body.String()
	if strings.Contains(body, "postgres://") || strings.Contains(body, "SELECT") {
		t.Fatalf("error body leaks internals: %q", body)
	}
}

func TestHandlerRejectsNonGET(t *testing.T) {
	m := New(nil, "public", time.Second)
	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, Path, nil)
	request = request.WithContext(context.Background())
	m.Handler().ServeHTTP(recorder, request)
	if recorder.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d, want 405", recorder.Code)
	}
}
