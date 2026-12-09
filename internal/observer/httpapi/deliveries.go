package httpapi

import (
	"net/http"
	"time"

	"github.com/taskmesh/taskmesh/internal/observer/auth"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
)

var deliveryQueryParams = map[string]bool{"after": true, "limit": true}

// observerEvent is the EVT-001 event of a delivery.
type observerEvent struct {
	EventID         string  `json:"event_id"`
	EventCursor     string  `json:"event_cursor"`
	EventKey        string  `json:"event_key"`
	EventType       string  `json:"event_type"`
	ProjectID       string  `json:"project_id"`
	ProjectName     string  `json:"project_name"`
	TaskID          string  `json:"task_id"`
	TaskTitle       string  `json:"task_title"`
	Status          string  `json:"status"`
	RunTaskRevision *int64  `json:"run_task_revision"`
	RunID           *string `json:"run_id"`
	Attempt         *int32  `json:"attempt"`
	SourceCursor    string  `json:"source_cursor"`
	BaseCommit      *string `json:"base_commit"`
	HeadCommit      *string `json:"head_commit"`
	ResultRef       *string `json:"result_ref"`
	CreatedAt       string  `json:"created_at"`
	TaskUpdatedAt   *string `json:"task_updated_at"`
}

// claimSummary is the active claim of the consumer.
type claimSummary struct {
	ClaimID        string `json:"claim_id"`
	Status         string `json:"status"`
	LeaseExpiresAt string `json:"lease_expires_at"`
	ClaimToken     int64  `json:"claim_token"`
}

// deliveryState is one Delivery of the OpenAPI contract.
type deliveryState struct {
	DeliveryID       string        `json:"delivery_id"`
	DeliveryCursor   string        `json:"delivery_cursor"`
	Status           string        `json:"status"`
	CreatedAt        string        `json:"created_at"`
	DeliveredAt      *string       `json:"delivered_at"`
	AckedAt          *string       `json:"acked_at"`
	SupersededAt     *string       `json:"superseded_at"`
	SupersededReason *string       `json:"superseded_reason"`
	Event            observerEvent `json:"event"`
	ActiveClaim      *claimSummary `json:"active_claim,omitempty"`
}

// deliveryList is the GET /deliveries response.
type deliveryList struct {
	Deliveries         []deliveryState `json:"deliveries"`
	NextDeliveryCursor *string         `json:"next_delivery_cursor"`
}

func (h *handler) deliveries(w http.ResponseWriter, r *http.Request, consumer auth.Consumer) {
	if !requireMethod(w, r, http.MethodGet) {
		return
	}
	values := r.URL.Query()
	if details, ok := checkQuery(values, deliveryQueryParams); !ok {
		invalidRequest(w, "the query contains an unknown or duplicated parameter", details)
		return
	}

	var after *int64
	if raw := values.Get("after"); raw != "" {
		seq, err := decodeDeliveryCursor(raw)
		if err != nil {
			invalidRequest(w, "the after cursor is invalid", nil)
			return
		}
		after = &seq
	}
	limit, err := parseLimit(values)
	if err != nil {
		invalidRequest(w, err.Error(), nil)
		return
	}
	if h.opts.Deliveries == nil {
		internalError(w)
		return
	}

	deliveries, hasMore, err := h.opts.Deliveries.ListDeliveries(
		r.Context(), consumer.ID, consumer.ProjectAllowlist, after, limit)
	if err != nil {
		internalError(w)
		return
	}

	response := deliveryList{Deliveries: make([]deliveryState, 0, len(deliveries))}
	for i := range deliveries {
		response.Deliveries = append(response.Deliveries, convertDelivery(&deliveries[i]))
	}
	if hasMore && len(deliveries) > 0 {
		next := encodeDeliveryCursor(deliveries[len(deliveries)-1].DeliveryCursor)
		response.NextDeliveryCursor = &next
	}
	writeJSON(w, http.StatusOK, response)
}

func convertDelivery(delivery *obspostgres.DeliveryRead) deliveryState {
	state := deliveryState{
		DeliveryID:       delivery.DeliveryID,
		DeliveryCursor:   encodeDeliveryCursor(delivery.DeliveryCursor),
		Status:           delivery.Status,
		CreatedAt:        formatTimeValue(delivery.CreatedAt),
		DeliveredAt:      formatTime(delivery.DeliveredAt),
		AckedAt:          formatTime(delivery.AckedAt),
		SupersededAt:     formatTime(delivery.SupersededAt),
		SupersededReason: delivery.SupersededReason,
		Event:            convertEvent(&delivery.Event),
	}
	if delivery.ActiveClaim != nil {
		state.ActiveClaim = &claimSummary{
			ClaimID:        delivery.ActiveClaim.ClaimID,
			Status:         delivery.ActiveClaim.Status,
			LeaseExpiresAt: formatTimeValue(delivery.ActiveClaim.LeaseExpiresAt),
			ClaimToken:     delivery.ActiveClaim.ClaimToken,
		}
	}
	return state
}

func convertEvent(event *obspostgres.EventRead) observerEvent {
	result := observerEvent{
		EventID:         event.EventID.String(),
		EventCursor:     encodeEventCursor(event.EventCursor),
		EventKey:        event.EventKey,
		EventType:       event.EventType,
		ProjectID:       event.ProjectID.String(),
		ProjectName:     event.ProjectName,
		TaskID:          event.TaskID.String(),
		TaskTitle:       event.TaskTitle,
		Status:          event.Status,
		RunTaskRevision: event.RunTaskRevision,
		Attempt:         event.Attempt,
		SourceCursor:    event.SourceCursor,
		BaseCommit:      event.BaseCommit,
		HeadCommit:      event.HeadCommit,
		ResultRef:       event.ResultRef,
		CreatedAt:       formatTimeValue(event.CreatedAt),
		TaskUpdatedAt:   formatTime(event.TaskUpdatedAt),
	}
	if event.RunID != nil {
		result.RunID = ptrString(event.RunID.String())
	}
	return result
}

func formatTime(value *time.Time) *string {
	if value == nil {
		return nil
	}
	formatted := formatTimeValue(*value)
	return &formatted
}

func formatTimeValue(value time.Time) string {
	return value.UTC().Format(time.RFC3339Nano)
}
