package httpapi

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"

	"github.com/taskmesh/taskmesh/internal/observer/auth"
	obspostgres "github.com/taskmesh/taskmesh/internal/observer/store/postgres"
)

// maximumRequestKeyLength bounds the idempotency key (OBSSEC-005).
const maximumRequestKeyLength = 256

type ackRequest struct {
	RequestKey string `json:"request_key"`
}

func (h *handler) ack(w http.ResponseWriter, r *http.Request, consumer auth.Consumer) {
	if !requireMethod(w, r, http.MethodPost) {
		return
	}
	deliveryID := r.PathValue("id")
	if deliveryID == "" || len(deliveryID) > 256 {
		writeError(w, codeNotFound, "the delivery does not exist", nil)
		return
	}

	var body ackRequest
	if !h.decodeStrictBody(w, r, &body) {
		return
	}
	if body.RequestKey == "" {
		invalidRequest(w, "request_key is required", map[string]any{"field": "request_key"})
		return
	}
	if len(body.RequestKey) > maximumRequestKeyLength {
		invalidRequest(w, "request_key is too long", map[string]any{"field": "request_key"})
		return
	}
	if h.opts.Deliveries == nil {
		internalError(w)
		return
	}

	fingerprint := ackFingerprint(deliveryID, body.RequestKey)
	var expiredDelivery obspostgres.DeliveryExpiredError
	result, err := h.opts.Deliveries.Ack(
		r.Context(), consumer.ID, consumer.ProjectAllowlist, deliveryID, body.RequestKey, fingerprint)
	if err != nil {
		switch {
		case errors.Is(err, obspostgres.ErrDeliveryNotFound):
			writeError(w, codeNotFound, "the delivery does not exist", nil)
		case errors.Is(err, obspostgres.ErrDeliveryForbidden):
			writeError(w, codeForbidden, "the delivery is not accessible to the consumer", nil)
		case errors.Is(err, obspostgres.ErrIdempotencyConflict):
			writeError(w, codeIdempotencyConflict,
				"request_key was already used with a different request", nil)
		case errors.As(err, &expiredDelivery):
			invalidRequest(w, "the delivery has expired", map[string]any{"reason": "expired"})
		default:
			internalError(w)
		}
		return
	}

	if h.opts.Logger != nil {
		h.opts.Logger.Debug("observer api ack",
			"consumer_id", consumer.ID,
			"delivery_id", result.DeliveryID,
			"result", result.Status)
	}
	writeJSON(w, http.StatusOK, result)
}

// ackFingerprint is the canonical fingerprint of the ack payload and target.
func ackFingerprint(deliveryID, requestKey string) string {
	sum := sha256.Sum256([]byte("ack|" + deliveryID + "|" + requestKey))
	return hex.EncodeToString(sum[:])
}
