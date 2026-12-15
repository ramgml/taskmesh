// Package metrics implements the Prometheus metrics of the observer
// (RET-003). The endpoint is served only on the loopback administrative
// listener; labels are bounded to consumer_id, project_id and error code.
package metrics

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/observer/source"
)

// Path is the administrative metrics endpoint.
const Path = "/metrics"

// ContentType is the Prometheus text exposition content type.
const ContentType = "text/plain; version=0.0.4; charset=utf-8"

// DefaultTimeout bounds the database queries of one scrape.
const DefaultTimeout = 5 * time.Second

// pollBuckets are the upper bounds of observer_poll_duration_seconds.
var pollBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

// PendingDelivery is one labeled pending deliveries sample.
type PendingDelivery struct {
	ConsumerID string
	ProjectID  string
	Count      int64
}

// GaugeValues holds the database-derived gauges of one scrape.
type GaugeValues struct {
	Pending         []PendingDelivery
	OldestPending   float64
	EventLagSeconds float64
}

// Metrics records counters and exposes all observer metrics.
//
// The zero value is not usable: create it with New. Counters are safe for
// concurrent use; gauges are read from the database on each scrape.
type Metrics struct {
	pool    *pgxpool.Pool
	reader  *source.Reader
	timeout time.Duration

	mu             sync.Mutex
	claimConflicts uint64
	apiErrors      map[string]uint64
	pollCounts     []uint64
	pollSum        float64
	pollCount      uint64
}

// New creates the metrics collector over the observer runtime pool.
func New(pool *pgxpool.Pool, taskMeshSchema string, timeout time.Duration) *Metrics {
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	return &Metrics{
		pool:       pool,
		reader:     source.NewReader(taskMeshSchema),
		timeout:    timeout,
		apiErrors:  make(map[string]uint64),
		pollCounts: make([]uint64, len(pollBuckets)),
	}
}

// RecordAPIError counts one consumer API error response by its code.
func (m *Metrics) RecordAPIError(code string) {
	if m == nil || code == "" {
		return
	}
	m.mu.Lock()
	m.apiErrors[code]++
	m.mu.Unlock()
}

// RecordClaimConflict counts one already_claimed response.
func (m *Metrics) RecordClaimConflict() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.claimConflicts++
	m.mu.Unlock()
}

// ObservePollDuration records the duration of one reconcile poll.
func (m *Metrics) ObservePollDuration(duration time.Duration) {
	if m == nil {
		return
	}
	if duration < 0 {
		duration = 0
	}
	seconds := duration.Seconds()
	m.mu.Lock()
	for i, bound := range pollBuckets {
		if seconds <= bound {
			m.pollCounts[i]++
		}
	}
	m.pollSum += seconds
	m.pollCount++
	m.mu.Unlock()
}

// Handler serves the Prometheus text exposition. A database error returns
// 503 with a generic body and never exposes the DSN, SQL or a stack trace.
func (m *Metrics) Handler() http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet {
			w.Header().Set("Allow", http.MethodGet)
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
			return
		}
		values, err := m.collect(r.Context())
		if err != nil {
			w.Header().Set("Content-Type", "text/plain; charset=utf-8")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = io.WriteString(w, "metrics unavailable\n")
			return
		}
		var buffer bytes.Buffer
		m.write(&buffer, values)
		w.Header().Set("Content-Type", ContentType)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(buffer.Bytes())
	})
}

func (m *Metrics) collect(parent context.Context) (GaugeValues, error) {
	if m == nil || m.pool == nil {
		return GaugeValues{}, errors.New("metrics: database pool is not configured")
	}
	ctx, cancel := context.WithTimeout(parent, m.timeout)
	defer cancel()

	var values GaugeValues

	rows, err := m.pool.Query(ctx, `
		SELECT d.consumer_id, e.project_id::text, count(*)
		FROM observer.observer_deliveries AS d
		JOIN observer.observer_events AS e ON e.event_id = d.event_id
		WHERE d.status = 'pending'
		GROUP BY d.consumer_id, e.project_id
		ORDER BY d.consumer_id, e.project_id`)
	if err != nil {
		return GaugeValues{}, fmt.Errorf("metrics: pending deliveries: %w", err)
	}
	for rows.Next() {
		var sample PendingDelivery
		if err := rows.Scan(&sample.ConsumerID, &sample.ProjectID, &sample.Count); err != nil {
			rows.Close()
			return GaugeValues{}, fmt.Errorf("metrics: scan pending deliveries: %w", err)
		}
		values.Pending = append(values.Pending, sample)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return GaugeValues{}, fmt.Errorf("metrics: pending deliveries: %w", err)
	}
	rows.Close()

	if err := m.pool.QueryRow(ctx, `
		SELECT GREATEST(COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0), 0)::double precision
		FROM observer.observer_deliveries
		WHERE status = 'pending'`).Scan(&values.OldestPending); err != nil {
		return GaugeValues{}, fmt.Errorf("metrics: oldest pending delivery: %w", err)
	}

	// When read_cursor is NULL (first start before snapshot recovery) the
	// event lag gauge stays 0 on purpose; it is not a scrape error.
	cursor, ok, err := m.reader.ReadCursor(ctx, m.pool, false)
	if err != nil {
		return GaugeValues{}, fmt.Errorf("metrics: read cursor: %w", err)
	}
	if ok {
		query := "SELECT GREATEST(COALESCE(EXTRACT(EPOCH FROM (now() - min(created_at))), 0), 0)::double precision " +
			"FROM " + m.reader.View("observer_event_metadata") + " WHERE source_cursor > $1"
		if err := m.pool.QueryRow(ctx, query, cursor).Scan(&values.EventLagSeconds); err != nil {
			if !errors.Is(err, pgx.ErrNoRows) {
				return GaugeValues{}, fmt.Errorf("metrics: event lag: %w", err)
			}
		}
	}

	return values, nil
}

type counterSnapshot struct {
	claimConflicts uint64
	apiErrors      map[string]uint64
	pollCounts     []uint64
	pollSum        float64
	pollCount      uint64
}

func (m *Metrics) snapshot() counterSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	errorsCopy := make(map[string]uint64, len(m.apiErrors))
	for code, count := range m.apiErrors {
		errorsCopy[code] = count
	}
	counts := make([]uint64, len(m.pollCounts))
	copy(counts, m.pollCounts)
	return counterSnapshot{
		claimConflicts: m.claimConflicts,
		apiErrors:      errorsCopy,
		pollCounts:     counts,
		pollSum:        m.pollSum,
		pollCount:      m.pollCount,
	}
}

func (m *Metrics) write(w io.Writer, values GaugeValues) {
	counters := m.snapshot()

	fmt.Fprintln(w, "# HELP observer_pending_deliveries Number of pending deliveries by consumer and project.")
	fmt.Fprintln(w, "# TYPE observer_pending_deliveries gauge")
	for _, sample := range values.Pending {
		fmt.Fprintf(w, "observer_pending_deliveries{consumer_id=\"%s\",project_id=\"%s\"} %s\n",
			escapeLabel(sample.ConsumerID), escapeLabel(sample.ProjectID),
			strconv.FormatInt(sample.Count, 10))
	}

	fmt.Fprintln(w, "# HELP observer_oldest_pending_age_seconds Age in seconds of the oldest pending delivery; 0 when none.")
	fmt.Fprintln(w, "# TYPE observer_oldest_pending_age_seconds gauge")
	fmt.Fprintf(w, "observer_oldest_pending_age_seconds %s\n",
		strconv.FormatFloat(values.OldestPending, 'f', -1, 64))

	fmt.Fprintln(w, "# HELP observer_event_lag_seconds Age in seconds of the oldest unprocessed TaskMesh audit event; 0 when caught up.")
	fmt.Fprintln(w, "# TYPE observer_event_lag_seconds gauge")
	fmt.Fprintf(w, "observer_event_lag_seconds %s\n",
		strconv.FormatFloat(values.EventLagSeconds, 'f', -1, 64))

	fmt.Fprintln(w, "# HELP observer_claim_conflicts_total Number of already_claimed responses.")
	fmt.Fprintln(w, "# TYPE observer_claim_conflicts_total counter")
	fmt.Fprintf(w, "observer_claim_conflicts_total %d\n", counters.claimConflicts)

	fmt.Fprintln(w, "# HELP observer_api_errors_total Number of consumer API error responses by code.")
	fmt.Fprintln(w, "# TYPE observer_api_errors_total counter")
	codes := make([]string, 0, len(counters.apiErrors))
	for code := range counters.apiErrors {
		codes = append(codes, code)
	}
	sort.Strings(codes)
	for _, code := range codes {
		fmt.Fprintf(w, "observer_api_errors_total{code=\"%s\"} %d\n",
			escapeLabel(code), counters.apiErrors[code])
	}

	fmt.Fprintln(w, "# HELP observer_poll_duration_seconds Duration of one reconcile poll in seconds.")
	fmt.Fprintln(w, "# TYPE observer_poll_duration_seconds histogram")
	for i, bound := range pollBuckets {
		fmt.Fprintf(w, "observer_poll_duration_seconds_bucket{le=%q} %d\n",
			strconv.FormatFloat(bound, 'g', -1, 64), counters.pollCounts[i])
	}
	fmt.Fprintf(w, "observer_poll_duration_seconds_bucket{le=\"+Inf\"} %d\n", counters.pollCount)
	fmt.Fprintf(w, "observer_poll_duration_seconds_sum %s\n",
		strconv.FormatFloat(counters.pollSum, 'f', -1, 64))
	fmt.Fprintf(w, "observer_poll_duration_seconds_count %d\n", counters.pollCount)
}

// escapeLabel escapes a Prometheus label value. Prometheus text exposition
// defines only the escapes \\, \" and \n; a carriage return has no escape and
// is replaced with a space so the exposition stays valid and single-line.
func escapeLabel(value string) string {
	var b strings.Builder
	for _, r := range value {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteByte(' ')
		default:
			b.WriteRune(r)
		}
	}
	return b.String()
}
