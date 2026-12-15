//go:build integration

package observer_test

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/taskmesh/taskmesh/internal/observer/httpapi"
)

// TestAPIConsumerIsolationAndRevocation covers the API part of ACC-OBS-021:
// a token of one consumer does not access deliveries of another consumer of
// the same project, and revocation immediately forbids API access.
func TestAPIConsumerIsolationAndRevocation(t *testing.T) {
	f := newObserverFixture(t)
	server, store := startAPI(t, f, nil)
	project := uuid.MustParse(fixtureProject)
	consumerA, tokenA := newAPIConsumer(t, store, "acc021-a", project)
	_, tokenB := newAPIConsumer(t, store, "acc021-b", project)

	const taskID = "c1000000-0000-4000-8000-000000000001"
	const runID = "c2000000-0000-4000-8000-000000000001"
	seedReviewState(f, t, taskID, runID, fixtureProject, fixtureHeadA,
		time.Date(2026, 12, 10, 9, 0, 0, 0, time.UTC))
	pollOnce(f, t)

	listA := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, tokenA, "")
	if listA.Status != http.StatusOK {
		t.Fatalf("A GET deliveries = %d: %s", listA.Status, listA.Body)
	}
	var deliveriesA deliveryListPayload
	decodeJSON(t, listA, &deliveriesA)
	if len(deliveriesA.Deliveries) != 1 {
		t.Fatalf("A deliveries = %d, want 1", len(deliveriesA.Deliveries))
	}
	deliveryA := deliveriesA.Deliveries[0].DeliveryID

	listB := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, tokenB, "")
	if listB.Status != http.StatusOK {
		t.Fatalf("B GET deliveries = %d: %s", listB.Status, listB.Body)
	}
	var deliveriesB deliveryListPayload
	decodeJSON(t, listB, &deliveriesB)
	if len(deliveriesB.Deliveries) != 1 {
		t.Fatalf("B deliveries = %d, want 1", len(deliveriesB.Deliveries))
	}
	deliveryB := deliveriesB.Deliveries[0].DeliveryID
	if deliveryA == deliveryB {
		t.Fatal("two consumers received the same delivery_id")
	}

	foreign := apiRequest(t, server, http.MethodPost,
		httpapi.DeliveriesPath+"/"+deliveryB+"/ack", tokenA,
		`{"request_key":"acc021-cross-consumer"}`)
	if foreign.Status != http.StatusForbidden {
		t.Fatalf("A ack of B delivery = %d: %s", foreign.Status, foreign.Body)
	}

	if _, err := store.Revoke(context.Background(), consumerA.ID); err != nil {
		t.Fatalf("Revoke(A): %v", err)
	}
	revoked := apiRequest(t, server, http.MethodGet, httpapi.DeliveriesPath, tokenA, "")
	if revoked.Status != http.StatusForbidden {
		t.Fatalf("revoked A GET deliveries = %d: %s", revoked.Status, revoked.Body)
	}
	if code := errorCode(t, revoked); code != "forbidden" {
		t.Fatalf("revoked A error code = %q, want forbidden", code)
	}
}
