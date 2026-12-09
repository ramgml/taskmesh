// Package postgres writes the observer outbox.
//
// It owns the transactional state changes of OBS-IMP-005: event insertion,
// delivery creation, supersede and the delivery mutation journal. The
// delivery_cursor invariant (STORE-023, implementation notes §9) is enforced
// here: every real mutation takes nextval of
// observer_delivery_mutations_mutation_seq_seq and uses the same value for
// the journal row and observer_deliveries.delivery_cursor in one transaction.
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/taskmesh/taskmesh/internal/observer/events"
)

// Mutation sequence of observer_delivery_mutations.mutation_seq (STORE-023).
const mutationSequence = "observer.observer_delivery_mutations_mutation_seq_seq"

// Writer applies observer outbox mutations.
type Writer struct {
	pool *pgxpool.Pool
}

// NewWriter creates a writer over the observer schema.
func NewWriter(pool *pgxpool.Pool) *Writer {
	return &Writer{pool: pool}
}

// InsertEvent inserts the event when its event_key is new. The return value
// reports whether the row was actually inserted; an existing event_key is not
// an error (EVT-004).
func (w *Writer) InsertEvent(ctx context.Context, tx pgx.Tx, event *events.Event) (bool, error) {
	runRevision, err := int32OrNil(event.RunTaskRevision)
	if err != nil {
		return false, err
	}

	tag, err := tx.Exec(ctx,
		`INSERT INTO observer.observer_events
			(event_id, event_key, event_type, project_id, project_name, task_id, task_title,
			 status, run_task_revision, run_id, attempt, source_cursor,
			 base_commit, head_commit, result_ref, payload, task_updated_at, created_at, updated_at)
		 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $18)
		 ON CONFLICT (event_key) DO NOTHING`,
		event.EventID, event.EventKey, event.EventType, event.ProjectID, event.ProjectName,
		event.TaskID, event.TaskTitle, event.Status, runRevision, event.RunID, event.Attempt,
		event.SourceCursor, event.BaseCommit, event.HeadCommit, event.ResultRef, event.Payload,
		event.TaskUpdatedAt, event.CreatedAt)
	if err != nil {
		return false, fmt.Errorf("store: insert event %s: %w", event.EventKey, err)
	}
	return tag.RowsAffected() == 1, nil
}

// CreateDeliveries creates one delivery per currently enabled subscription
// that includes the event type (ROUTE-001, STORE-002a). Deliveries are only
// created for the moment of event creation: an already existing event never
// receives retroactive deliveries.
func (w *Writer) CreateDeliveries(ctx context.Context, tx pgx.Tx,
	eventID uuid.UUID, projectID uuid.UUID, eventType string, at time.Time) (int, error) {
	rows, err := tx.Query(ctx,
		`SELECT s.consumer_id
		 FROM observer.observer_subscriptions AS s
		 JOIN observer.observer_consumers AS c ON c.consumer_id = s.consumer_id
		 WHERE s.project_id = $1
		   AND s.enabled
		   AND c.enabled
		   AND c.revoked_at IS NULL
		   AND $2 = ANY(s.event_types)
		   AND $1 = ANY(c.project_allowlist)
		 ORDER BY s.consumer_id`,
		projectID, eventType)
	if err != nil {
		return 0, fmt.Errorf("store: read event subscriptions: %w", err)
	}

	var consumers []string
	for rows.Next() {
		var consumerID string
		if err := rows.Scan(&consumerID); err != nil {
			rows.Close()
			return 0, fmt.Errorf("store: scan event subscription: %w", err)
		}
		consumers = append(consumers, consumerID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("store: read event subscriptions: %w", err)
	}
	rows.Close()

	created := 0
	for _, consumerID := range consumers {
		deliveryID := "dlv_" + uuid.NewString()
		sequence, err := nextMutationSeq(ctx, tx)
		if err != nil {
			return created, err
		}

		tag, err := tx.Exec(ctx,
			`INSERT INTO observer.observer_deliveries
				(delivery_id, delivery_cursor, event_id, consumer_id, status, created_at)
			 VALUES ($1, $2, $3, $4, 'pending', $5)
			 ON CONFLICT (event_id, consumer_id) DO NOTHING`,
			deliveryID, sequence, eventID, consumerID, at)
		if err != nil {
			return created, fmt.Errorf("store: insert delivery: %w", err)
		}
		if tag.RowsAffected() != 1 {
			continue
		}
		if err := insertMutation(ctx, tx, sequence, deliveryID, "create", nil, at); err != nil {
			return created, err
		}
		created++
	}
	return created, nil
}

// SupersedeEvent marks an event and all of its not-yet-superseded deliveries
// as superseded (STORE-018). Every delivery receives a journal row and a new
// delivery_cursor. The boolean result reports whether the event was newly
// superseded.
func (w *Writer) SupersedeEvent(ctx context.Context, tx pgx.Tx,
	eventID uuid.UUID, reason string, at time.Time) (bool, int, error) {
	tag, err := tx.Exec(ctx,
		`UPDATE observer.observer_events
		 SET superseded_at = $2, superseded_reason = $3, updated_at = now()
		 WHERE event_id = $1 AND superseded_at IS NULL`,
		eventID, at, reason)
	if err != nil {
		return false, 0, fmt.Errorf("store: supersede event %s: %w", eventID, err)
	}
	if tag.RowsAffected() == 0 {
		return false, 0, nil
	}

	rows, err := tx.Query(ctx,
		`SELECT delivery_id FROM observer.observer_deliveries
		 WHERE event_id = $1 AND superseded_at IS NULL ORDER BY delivery_id`, eventID)
	if err != nil {
		return true, 0, fmt.Errorf("store: read event deliveries: %w", err)
	}
	var deliveryIDs []string
	for rows.Next() {
		var deliveryID string
		if err := rows.Scan(&deliveryID); err != nil {
			rows.Close()
			return true, 0, fmt.Errorf("store: scan event delivery: %w", err)
		}
		deliveryIDs = append(deliveryIDs, deliveryID)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return true, 0, fmt.Errorf("store: read event deliveries: %w", err)
	}
	rows.Close()

	superseded := 0
	for _, deliveryID := range deliveryIDs {
		sequence, err := nextMutationSeq(ctx, tx)
		if err != nil {
			return true, superseded, err
		}
		if _, err := tx.Exec(ctx,
			`UPDATE observer.observer_deliveries
			 SET superseded_at = $2, superseded_reason = $3, delivery_cursor = $4
			 WHERE delivery_id = $1`,
			deliveryID, at, reason, sequence); err != nil {
			return true, superseded, fmt.Errorf("store: supersede delivery %s: %w", deliveryID, err)
		}
		if err := insertMutation(ctx, tx, sequence, deliveryID, "supersede", &at, at); err != nil {
			return true, superseded, err
		}
		superseded++
	}
	return true, superseded, nil
}

func nextMutationSeq(ctx context.Context, tx pgx.Tx) (int64, error) {
	var sequence int64
	if err := tx.QueryRow(ctx, "SELECT nextval('"+mutationSequence+"')").Scan(&sequence); err != nil {
		return 0, fmt.Errorf("store: allocate mutation sequence: %w", err)
	}
	return sequence, nil
}

func insertMutation(ctx context.Context, tx pgx.Tx, sequence int64, deliveryID, mutation string,
	supersededAt *time.Time, changedAt time.Time) error {
	if _, err := tx.Exec(ctx,
		`INSERT INTO observer.observer_delivery_mutations
			(mutation_seq, delivery_id, mutation, superseded_at, changed_at)
		 VALUES ($1, $2, $3, $4, $5)`,
		sequence, deliveryID, mutation, supersededAt, changedAt); err != nil {
		return fmt.Errorf("store: insert delivery mutation: %w", err)
	}
	return nil
}

func int32OrNil(value *int64) (*int32, error) {
	if value == nil {
		return nil, nil
	}
	if *value < 0 || *value > 1<<31-1 {
		return nil, fmt.Errorf("store: run_task_revision %d does not fit in integer", *value)
	}
	result := int32(*value)
	return &result, nil
}
