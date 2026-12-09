//go:build integration

package observer_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	observerauth "github.com/taskmesh/taskmesh/internal/observer/auth"
	"github.com/taskmesh/taskmesh/internal/observer/testkit"
)

// runtimeStore builds an auth store whose pool runs as the observer runtime
// role. The administrative testkit pool stays available for fixtures.
func runtimeStore(t *testing.T, h *testkit.Harness, logger *slog.Logger) *observerauth.Store {
	t.Helper()

	cfg, err := pgxpool.ParseConfig(h.DSN)
	if err != nil {
		t.Fatalf("parse the test DSN: %v", err)
	}
	cfg.MaxConns = 2
	cfg.MinConns = 0
	cfg.AfterConnect = func(ctx context.Context, conn *pgx.Conn) error {
		_, err := conn.Exec(ctx, "SET ROLE "+testkit.RuntimeRole)
		return err
	}

	pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("connect as the runtime role: %v", err)
	}
	t.Cleanup(pool.Close)

	return observerauth.NewStore(pool).WithLogger(logger)
}

type bootstrapFixture struct {
	consumer observerauth.Consumer
	token    string
	project  uuid.UUID
}

func bootstrapConsumer(t *testing.T, store *observerauth.Store, name string) bootstrapFixture {
	t.Helper()

	project := uuid.New()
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
	return bootstrapFixture{consumer: result.Consumer, token: result.Token, project: project}
}

// TestObserverAuthBootstrapRotateRevoke verifies ACC-OBS-023: bootstrap
// creates the consumer, allowlist and subscription and returns the token once;
// rotation invalidates the old token; revocation rejects the current token.
func TestObserverAuthBootstrapRotateRevoke(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	store := runtimeStore(t, h, nil)
	ctx := context.Background()

	project := uuid.New()
	result, err := store.Bootstrap(ctx, observerauth.BootstrapOptions{
		DisplayName: "opencode-plugin",
		Projects:    []uuid.UUID{project},
		Subscriptions: []observerauth.SubscriptionOptions{{
			ProjectID:  project,
			EventTypes: observerauth.DefaultEventTypes,
		}},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	if result.Token == "" {
		t.Fatal("Bootstrap returned an empty token")
	}
	if !strings.HasPrefix(result.Token, observerauth.TokenScheme) {
		t.Fatalf("token %q does not use the observer scheme", result.Token)
	}
	if len(result.Subscriptions) != 1 || result.Subscriptions[0].ProjectID != project {
		t.Fatalf("bootstrap subscriptions = %+v", result.Subscriptions)
	}

	// The database stores only the hash and the short diagnostic prefix.
	var tokenHash, tokenPrefix string
	if err := h.Pool.QueryRow(ctx, `
		SELECT token_hash, COALESCE(token_prefix, '')
		FROM observer.observer_consumers WHERE consumer_id = $1`,
		result.Consumer.ID).Scan(&tokenHash, &tokenPrefix); err != nil {
		t.Fatalf("read the stored consumer: %v", err)
	}
	if tokenHash != observerauth.HashToken(result.Token) {
		t.Fatal("the stored hash does not match the raw token")
	}
	if tokenHash == result.Token || strings.Contains(tokenHash, result.Token) {
		t.Fatal("the raw token is stored in the database")
	}
	if tokenPrefix == result.Token {
		t.Fatal("the token prefix is the full raw token")
	}

	authenticated, err := store.Authenticate(ctx, result.Token)
	if err != nil {
		t.Fatalf("Authenticate: %v", err)
	}
	if authenticated.ID != result.Consumer.ID {
		t.Fatalf("Authenticate consumer = %s, want %s", authenticated.ID, result.Consumer.ID)
	}
	if !authenticated.HasProject(project) {
		t.Fatal("the bootstrap project is missing from the allowlist")
	}

	rotated, err := store.RotateToken(ctx, result.Consumer.ID)
	if err != nil {
		t.Fatalf("RotateToken: %v", err)
	}
	if rotated == result.Token {
		t.Fatal("rotation returned the same token")
	}
	if _, err := store.Authenticate(ctx, result.Token); !errors.Is(err, observerauth.ErrInvalidToken) {
		t.Fatalf("the old token after rotation = %v, want ErrInvalidToken", err)
	}
	if _, err := store.Authenticate(ctx, rotated); err != nil {
		t.Fatalf("the new token after rotation: %v", err)
	}

	expired, err := store.Revoke(ctx, result.Consumer.ID)
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if expired != 0 {
		t.Fatalf("Revoke expired %d deliveries, want 0", expired)
	}
	if _, err := store.Authenticate(ctx, rotated); !errors.Is(err, observerauth.ErrRevoked) {
		t.Fatalf("the token after revoke = %v, want ErrRevoked", err)
	}

	var enabled bool
	var revokedAt *string
	if err := h.Pool.QueryRow(ctx, `
		SELECT enabled, revoked_at::text FROM observer.observer_consumers
		WHERE consumer_id = $1`, result.Consumer.ID).Scan(&enabled, &revokedAt); err != nil {
		t.Fatalf("read the revoked consumer: %v", err)
	}
	if enabled || revokedAt == nil {
		t.Fatalf("revoked consumer state = enabled=%t revoked_at=%v", enabled, revokedAt)
	}

	// A second bootstrap of the same name is a new consumer with a new token:
	// names are not identities.
	if _, err := store.Bootstrap(ctx, observerauth.BootstrapOptions{
		DisplayName: "opencode-plugin",
		Projects:    []uuid.UUID{project},
	}); err != nil {
		t.Fatalf("second Bootstrap: %v", err)
	}
}

// TestObserverAuthConsumerIsolation verifies the applicable part of
// ACC-OBS-021: a token identifies exactly one consumer, and its allowlist does
// not cover a foreign project.
func TestObserverAuthConsumerIsolation(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	store := runtimeStore(t, h, nil)
	ctx := context.Background()

	first := bootstrapConsumer(t, store, "first")
	second := bootstrapConsumer(t, store, "second")

	consumer, err := store.Authenticate(ctx, first.token)
	if err != nil {
		t.Fatalf("Authenticate(first): %v", err)
	}
	if consumer.ID != first.consumer.ID {
		t.Fatalf("first token mapped to %s, want %s", consumer.ID, first.consumer.ID)
	}
	if consumer.HasProject(second.project) {
		t.Fatal("first consumer sees the allowlist of the second consumer")
	}

	consumer, err = store.Authenticate(ctx, second.token)
	if err != nil {
		t.Fatalf("Authenticate(second): %v", err)
	}
	if consumer.ID != second.consumer.ID {
		t.Fatalf("second token mapped to %s, want %s", consumer.ID, second.consumer.ID)
	}
	if consumer.HasProject(first.project) {
		t.Fatal("second consumer sees the allowlist of the first consumer")
	}

	if _, err := store.Authenticate(ctx, "obs_unknown"); !errors.Is(err, observerauth.ErrInvalidToken) {
		t.Fatalf("unknown token = %v, want ErrInvalidToken", err)
	}
	if _, err := store.Authenticate(ctx, "  "); !errors.Is(err, observerauth.ErrInvalidToken) {
		t.Fatalf("blank token = %v, want ErrInvalidToken", err)
	}
}

// TestObserverAuthSubscriptionRules verifies the allowlist requirements:
// subscriptions are a subset of the allowlist, unknown event types are
// rejected and the allowlist never becomes empty.
func TestObserverAuthSubscriptionRules(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	store := runtimeStore(t, h, nil)
	ctx := context.Background()

	allowed := uuid.New()
	foreign := uuid.New()

	_, err := store.Bootstrap(ctx, observerauth.BootstrapOptions{
		DisplayName: "invalid",
		Projects:    []uuid.UUID{allowed},
		Subscriptions: []observerauth.SubscriptionOptions{{
			ProjectID:  foreign,
			EventTypes: observerauth.DefaultEventTypes,
		}},
	})
	if !errors.Is(err, observerauth.ErrInvalidRequest) {
		t.Fatalf("bootstrap with a subscription outside the allowlist = %v", err)
	}

	_, err = store.Bootstrap(ctx, observerauth.BootstrapOptions{
		DisplayName: "no allowlist",
	})
	if !errors.Is(err, observerauth.ErrInvalidRequest) {
		t.Fatalf("bootstrap without an allowlist = %v", err)
	}

	fixture := bootstrapConsumer(t, store, "rules")

	if err := store.AddSubscription(ctx, fixture.consumer.ID, foreign, observerauth.DefaultEventTypes); !errors.Is(err, observerauth.ErrInvalidRequest) {
		t.Fatalf("subscription outside the allowlist = %v, want ErrInvalidRequest", err)
	}
	if err := store.AddSubscription(ctx, fixture.consumer.ID, fixture.project, []string{"unknown"}); !errors.Is(err, observerauth.ErrInvalidRequest) {
		t.Fatalf("subscription with an unknown event type = %v, want ErrInvalidRequest", err)
	}
	if err := store.RemoveProject(ctx, fixture.consumer.ID, fixture.project); !errors.Is(err, observerauth.ErrInvalidRequest) {
		t.Fatalf("removing the last project = %v, want ErrInvalidRequest", err)
	}

	added := uuid.New()
	if err := store.AddProject(ctx, fixture.consumer.ID, added); err != nil {
		t.Fatalf("AddProject: %v", err)
	}
	if err := store.AddSubscription(ctx, fixture.consumer.ID, added, []string{"review_ready", "done"}); err != nil {
		t.Fatalf("AddSubscription: %v", err)
	}
	subscriptions, err := store.Subscriptions(ctx, fixture.consumer.ID)
	if err != nil {
		t.Fatalf("Subscriptions: %v", err)
	}
	if len(subscriptions) != 2 {
		t.Fatalf("subscriptions = %d, want 2", len(subscriptions))
	}

	if err := store.RemoveProject(ctx, fixture.consumer.ID, added); err != nil {
		t.Fatalf("RemoveProject: %v", err)
	}
	subscriptions, err = store.Subscriptions(ctx, fixture.consumer.ID)
	if err != nil {
		t.Fatalf("Subscriptions after RemoveProject: %v", err)
	}
	if len(subscriptions) != 1 || subscriptions[0].ProjectID != fixture.project {
		t.Fatalf("subscriptions after RemoveProject = %+v", subscriptions)
	}
}

// TestObserverAuthRevokeExpiresDeliveries verifies R5/STORE-023: revoke moves
// pending and delivered deliveries to expired, writes one journal row per
// delivery and sets delivery_cursor to that mutation_seq in one transaction.
func TestObserverAuthRevokeExpiresDeliveries(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	store := runtimeStore(t, h, nil)
	ctx := context.Background()

	fixture := bootstrapConsumer(t, store, "revoked")
	other := bootstrapConsumer(t, store, "untouched")

	eventPending := uuid.New()
	insertAuthEvent(t, h, eventPending, fixture.project)
	eventDelivered := uuid.New()
	insertAuthEvent(t, h, eventDelivered, fixture.project)
	eventAcked := uuid.New()
	insertAuthEvent(t, h, eventAcked, fixture.project)
	otherEventID := uuid.New()
	insertAuthEvent(t, h, otherEventID, other.project)

	pendingCursor := insertAuthDelivery(t, h, "dlv_pending", eventPending, fixture.consumer.ID, "pending")
	deliveredCursor := insertAuthDelivery(t, h, "dlv_delivered", eventDelivered, fixture.consumer.ID, "delivered")
	ackedCursor := insertAuthDelivery(t, h, "dlv_acked", eventAcked, fixture.consumer.ID, "acked")
	foreignCursor := insertAuthDelivery(t, h, "dlv_foreign", otherEventID, other.consumer.ID, "pending")

	expired, err := store.Revoke(ctx, fixture.consumer.ID)
	if err != nil {
		t.Fatalf("Revoke: %v", err)
	}
	if expired != 2 {
		t.Fatalf("Revoke expired %d deliveries, want 2", expired)
	}

	for _, deliveryID := range []string{"dlv_pending", "dlv_delivered"} {
		var status string
		var cursor int64
		var expiredAt *string
		if err := h.Pool.QueryRow(ctx, `
			SELECT status, delivery_cursor, expired_at::text
			FROM observer.observer_deliveries WHERE delivery_id = $1`,
			deliveryID).Scan(&status, &cursor, &expiredAt); err != nil {
			t.Fatalf("read %s: %v", deliveryID, err)
		}
		if status != "expired" || expiredAt == nil {
			t.Fatalf("%s = status=%q expired_at=%v", deliveryID, status, expiredAt)
		}

		var mutation string
		var journalSeq int64
		if err := h.Pool.QueryRow(ctx, `
			SELECT mutation, mutation_seq
			FROM observer.observer_delivery_mutations
			WHERE delivery_id = $1
			ORDER BY mutation_seq DESC LIMIT 1`, deliveryID).Scan(&mutation, &journalSeq); err != nil {
			t.Fatalf("read the journal of %s: %v", deliveryID, err)
		}
		if mutation != "expired" {
			t.Fatalf("%s last mutation = %q, want expired", deliveryID, mutation)
		}
		if cursor != journalSeq {
			t.Fatalf("%s delivery_cursor = %d, journal mutation_seq = %d", deliveryID, cursor, journalSeq)
		}
	}

	// acked releases are not expired, and their cursor is unchanged.
	var ackedStatus string
	var ackedAfter int64
	if err := h.Pool.QueryRow(ctx, `
		SELECT status, delivery_cursor FROM observer.observer_deliveries
		WHERE delivery_id = 'dlv_acked'`).Scan(&ackedStatus, &ackedAfter); err != nil {
		t.Fatalf("read the acked delivery: %v", err)
	}
	if ackedStatus != "acked" || ackedAfter != ackedCursor {
		t.Fatalf("acked delivery = status=%q cursor=%d, want acked/%d",
			ackedStatus, ackedAfter, ackedCursor)
	}

	// A foreign consumer keeps its pending delivery and its cursor.
	var foreignStatus string
	var foreignAfter int64
	if err := h.Pool.QueryRow(ctx, `
		SELECT status, delivery_cursor FROM observer.observer_deliveries
		WHERE delivery_id = 'dlv_foreign'`).Scan(&foreignStatus, &foreignAfter); err != nil {
		t.Fatalf("read the foreign delivery: %v", err)
	}
	if foreignStatus != "pending" || foreignAfter != foreignCursor {
		t.Fatalf("foreign delivery = status=%q cursor=%d, want pending/%d",
			foreignStatus, foreignAfter, foreignCursor)
	}

	// The expired cursors are above the cursors of the delivered rows.
	if pendingCursor >= ackedCursor || deliveredCursor >= ackedCursor {
		t.Fatalf("fixture cursors are not ordered: pending=%d delivered=%d acked=%d",
			pendingCursor, deliveredCursor, ackedCursor)
	}
}

// TestObserverAuthRemoveSubscriptionExpiresProjectDeliveries verifies that
// removing a subscription expires only that project's deliveries and keeps the
// other project actionable.
func TestObserverAuthRemoveSubscriptionExpiresProjectDeliveries(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	store := runtimeStore(t, h, nil)
	ctx := context.Background()

	projectA := uuid.New()
	projectB := uuid.New()
	result, err := store.Bootstrap(ctx, observerauth.BootstrapOptions{
		DisplayName: "two-projects",
		Projects:    []uuid.UUID{projectA, projectB},
		Subscriptions: []observerauth.SubscriptionOptions{
			{ProjectID: projectA, EventTypes: observerauth.DefaultEventTypes},
			{ProjectID: projectB, EventTypes: observerauth.DefaultEventTypes},
		},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}

	eventA := uuid.New()
	eventB := uuid.New()
	insertAuthEvent(t, h, eventA, projectA)
	insertAuthEvent(t, h, eventB, projectB)
	insertAuthDelivery(t, h, "dlv_a", eventA, result.Consumer.ID, "pending")
	insertAuthDelivery(t, h, "dlv_b", eventB, result.Consumer.ID, "delivered")

	if err := store.RemoveSubscription(ctx, result.Consumer.ID, projectA); err != nil {
		t.Fatalf("RemoveSubscription: %v", err)
	}

	assertAuthDeliveryStatus(t, h, "dlv_a", "expired")
	assertAuthDeliveryStatus(t, h, "dlv_b", "delivered")

	if err := store.RemoveProject(ctx, result.Consumer.ID, projectB); err != nil {
		t.Fatalf("RemoveProject: %v", err)
	}
	assertAuthDeliveryStatus(t, h, "dlv_b", "expired")
}

// TestObserverAuthAuditDurable verifies that administrative operations write
// durable rows into observer.observer_audit in the operation transaction. The
// rows name the consumer and the operation, never carry a raw token, and stay
// append-only for the runtime role.
func TestObserverAuthAuditDurable(t *testing.T) {
	h := testkit.New(t, testkit.Options{})

	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, nil))
	store := runtimeStore(t, h, logger)
	ctx := context.Background()

	project := uuid.New()
	result, err := store.Bootstrap(ctx, observerauth.BootstrapOptions{
		DisplayName: "audited",
		Projects:    []uuid.UUID{project},
	})
	if err != nil {
		t.Fatalf("Bootstrap: %v", err)
	}
	added := uuid.New()
	if err := store.AddProject(ctx, result.Consumer.ID, added); err != nil {
		t.Fatalf("AddProject: %v", err)
	}
	if err := store.AddSubscription(ctx, result.Consumer.ID, added, []string{"review_ready"}); err != nil {
		t.Fatalf("AddSubscription: %v", err)
	}
	rotated, err := store.RotateToken(ctx, result.Consumer.ID)
	if err != nil {
		t.Fatalf("RotateToken: %v", err)
	}
	if _, err := store.Revoke(ctx, result.Consumer.ID); err != nil {
		t.Fatalf("Revoke: %v", err)
	}

	rows, err := h.Pool.Query(ctx, `
		SELECT consumer_id, operation, request_key_hash, result
		FROM observer.observer_audit
		WHERE consumer_id = $1
		ORDER BY audit_id`, result.Consumer.ID)
	if err != nil {
		t.Fatalf("read the durable audit rows: %v", err)
	}
	defer rows.Close()

	wantOperations := map[string]bool{
		"bootstrap":    false,
		"allowlist":    false,
		"subscription": false,
		"rotate_token": false,
		"revoke":       false,
	}
	var auditDump strings.Builder
	for rows.Next() {
		var consumerID, operation, requestKeyHash, auditResult string
		if err := rows.Scan(&consumerID, &operation, &requestKeyHash, &auditResult); err != nil {
			t.Fatalf("scan the durable audit row: %v", err)
		}
		if consumerID != result.Consumer.ID {
			t.Fatalf("audit row consumer_id = %q, want %q", consumerID, result.Consumer.ID)
		}
		if requestKeyHash == "" {
			t.Fatalf("audit row %q has an empty request_key_hash", operation)
		}
		if _, ok := wantOperations[operation]; ok {
			wantOperations[operation] = true
		}
		auditDump.WriteString(consumerID + "|" + operation + "|" + requestKeyHash + "|" + auditResult + "\n")
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate the durable audit rows: %v", err)
	}
	for operation, found := range wantOperations {
		if !found {
			t.Errorf("observer_audit has no row for operation %q", operation)
		}
	}

	if result.Consumer.TokenPrefix == "" {
		t.Fatal("Bootstrap returned an empty token prefix")
	}
	auditText := auditDump.String()

	// Neither a raw token nor any prefix material may reach the durable audit
	// rows or the structured log.
	for _, secret := range []string{result.Token, rotated} {
		if strings.Contains(auditText, secret) {
			t.Fatalf("observer_audit contains a raw token: %q", auditText)
		}
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("the audit log contains a raw token: %q", logs.String())
		}
	}
	// Compare against the actual token prefix (scheme plus 6 random bytes,
	// i.e. 8 base64url characters), not an arbitrary slice of the token.
	for _, candidate := range []string{
		result.Consumer.TokenPrefix,
		strings.TrimPrefix(result.Consumer.TokenPrefix, observerauth.TokenScheme),
	} {
		if candidate == "" {
			continue
		}
		if strings.Contains(auditText, candidate) {
			t.Fatalf("observer_audit contains the token prefix %q", candidate)
		}
		if strings.Contains(logs.String(), candidate) {
			t.Fatalf("the audit log contains the token prefix %q", candidate)
		}
	}

	// The structured log stays as a second, redacted channel.
	output := logs.String()
	if !strings.Contains(output, "observer admin operation") {
		t.Fatalf("audit log is missing: %q", output)
	}
	if !strings.Contains(output, result.Consumer.ID) {
		t.Fatalf("audit log does not name the consumer: %q", output)
	}

	// audit remains append-only for the runtime role.
	requireSQLState(t, h.ExecAsRole(testkit.RuntimeRole,
		`UPDATE observer.observer_audit SET result = result`), "42501")
	requireSQLState(t, h.ExecAsRole(testkit.RuntimeRole,
		`DELETE FROM observer.observer_audit`), "42501")
}

// TestObserverAuthRevokeIsIdempotent verifies that a second and a third revoke
// of the same consumer succeed, keep the original revoked_at and do not append
// new expired journal rows.
func TestObserverAuthRevokeIsIdempotent(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	store := runtimeStore(t, h, nil)
	ctx := context.Background()

	fixture := bootstrapConsumer(t, store, "revoke-repeated")

	eventPending := uuid.New()
	insertAuthEvent(t, h, eventPending, fixture.project)
	eventDelivered := uuid.New()
	insertAuthEvent(t, h, eventDelivered, fixture.project)
	insertAuthDelivery(t, h, "dlv_pending", eventPending, fixture.consumer.ID, "pending")
	insertAuthDelivery(t, h, "dlv_delivered", eventDelivered, fixture.consumer.ID, "delivered")

	firstExpired, err := store.Revoke(ctx, fixture.consumer.ID)
	if err != nil {
		t.Fatalf("first Revoke: %v", err)
	}
	if firstExpired != 2 {
		t.Fatalf("first Revoke expired %d deliveries, want 2", firstExpired)
	}
	revokedAt := readAuthRevokedAt(t, h, fixture.consumer.ID)
	journalAfterFirst := countAuthDeliveryJournal(t, h, fixture.consumer.ID)
	if journalAfterFirst != 4 {
		t.Fatalf("journal after the first revoke = %d, want 4 (2 creates + 2 expired)",
			journalAfterFirst)
	}

	for attempt := 2; attempt <= 3; attempt++ {
		expired, err := store.Revoke(ctx, fixture.consumer.ID)
		if err != nil {
			t.Fatalf("Revoke attempt %d: %v", attempt, err)
		}
		if expired != 0 {
			t.Fatalf("Revoke attempt %d expired %d deliveries, want 0", attempt, expired)
		}
		if got := readAuthRevokedAt(t, h, fixture.consumer.ID); got != revokedAt {
			t.Fatalf("Revoke attempt %d changed revoked_at: %q -> %q", attempt, revokedAt, got)
		}
		if got := countAuthDeliveryJournal(t, h, fixture.consumer.ID); got != journalAfterFirst {
			t.Fatalf("Revoke attempt %d grew the journal: %d -> %d", attempt,
				journalAfterFirst, got)
		}
	}

	if _, err := store.Authenticate(ctx, fixture.token); !errors.Is(err, observerauth.ErrRevoked) {
		t.Fatalf("token after repeated revoke = %v, want ErrRevoked", err)
	}
}

// TestObserverAuthSubscriptionNarrowingExpiresRemovedTypes verifies R5: when
// AddSubscription replaces the event set with a narrower one, the pending and
// delivered deliveries of the removed types expire with a new journal row.
func TestObserverAuthSubscriptionNarrowingExpiresRemovedTypes(t *testing.T) {
	h := testkit.New(t, testkit.Options{})
	store := runtimeStore(t, h, nil)
	ctx := context.Background()

	// The bootstrap default covers review_ready, failed, blocked, cancelled.
	fixture := bootstrapConsumer(t, store, "narrowing")

	eventKept := uuid.New()
	insertAuthEventOfType(t, h, eventKept, fixture.project, "review_ready")
	eventFailed := uuid.New()
	insertAuthEventOfType(t, h, eventFailed, fixture.project, "failed")
	eventBlocked := uuid.New()
	insertAuthEventOfType(t, h, eventBlocked, fixture.project, "blocked")

	insertAuthDelivery(t, h, "dlv_kept", eventKept, fixture.consumer.ID, "pending")
	insertAuthDelivery(t, h, "dlv_failed", eventFailed, fixture.consumer.ID, "delivered")
	insertAuthDelivery(t, h, "dlv_blocked", eventBlocked, fixture.consumer.ID, "pending")

	if err := store.AddSubscription(ctx, fixture.consumer.ID, fixture.project,
		[]string{"review_ready"}); err != nil {
		t.Fatalf("AddSubscription narrowing: %v", err)
	}

	assertAuthDeliveryStatus(t, h, "dlv_kept", "pending")
	assertAuthDeliveryStatus(t, h, "dlv_failed", "expired")
	assertAuthDeliveryStatus(t, h, "dlv_blocked", "expired")

	var keptMutations int
	if err := h.Pool.QueryRow(ctx, `
		SELECT count(*) FROM observer.observer_delivery_mutations
		WHERE delivery_id = 'dlv_kept'`).Scan(&keptMutations); err != nil {
		t.Fatalf("count the retained journal: %v", err)
	}
	if keptMutations != 1 {
		t.Fatalf("dlv_kept journal rows = %d, want 1", keptMutations)
	}

	for _, deliveryID := range []string{"dlv_failed", "dlv_blocked"} {
		var cursor int64
		if err := h.Pool.QueryRow(ctx, `
			SELECT delivery_cursor FROM observer.observer_deliveries
			WHERE delivery_id = $1`, deliveryID).Scan(&cursor); err != nil {
			t.Fatalf("read %s cursor: %v", deliveryID, err)
		}
		var mutation string
		var seq int64
		if err := h.Pool.QueryRow(ctx, `
			SELECT mutation, mutation_seq
			FROM observer.observer_delivery_mutations
			WHERE delivery_id = $1
			ORDER BY mutation_seq DESC LIMIT 1`, deliveryID).Scan(&mutation, &seq); err != nil {
			t.Fatalf("read %s journal: %v", deliveryID, err)
		}
		if mutation != "expired" {
			t.Fatalf("%s last mutation = %q, want expired", deliveryID, mutation)
		}
		if cursor != seq {
			t.Fatalf("%s delivery_cursor = %d, journal mutation_seq = %d", deliveryID, cursor, seq)
		}
	}

	subscriptions, err := store.Subscriptions(ctx, fixture.consumer.ID)
	if err != nil {
		t.Fatalf("Subscriptions: %v", err)
	}
	if len(subscriptions) != 1 ||
		strings.Join(subscriptions[0].EventTypes, ",") != "review_ready" {
		t.Fatalf("subscription after narrowing = %+v", subscriptions)
	}
}

func insertAuthEvent(t *testing.T, h *testkit.Harness, eventID uuid.UUID, projectID uuid.UUID) {
	t.Helper()

	insertAuthEventOfType(t, h, eventID, projectID, "review_ready")
}

func insertAuthEventOfType(t *testing.T, h *testkit.Harness, eventID, projectID uuid.UUID,
	eventType string) {

	t.Helper()

	if _, err := h.Pool.Exec(context.Background(), `
		INSERT INTO observer.observer_events
			(event_id, event_key, event_type, project_id, project_name, task_id, task_title,
			 status, source_cursor)
		VALUES ($1, $2, $3, $4, 'alpha', $5, 'Task', 'review', $6)`,
		eventID.String(), eventID.String()+"|auth", eventType, projectID.String(),
		uuid.New().String(), "src1_"+eventID.String()); err != nil {
		t.Fatalf("insert event %s: %v", eventID, err)
	}
}

func readAuthRevokedAt(t *testing.T, h *testkit.Harness, consumerID string) string {
	t.Helper()

	var revokedAt *string
	if err := h.Pool.QueryRow(context.Background(), `
		SELECT revoked_at::text FROM observer.observer_consumers
		WHERE consumer_id = $1`, consumerID).Scan(&revokedAt); err != nil {
		t.Fatalf("read revoked_at: %v", err)
	}
	if revokedAt == nil {
		t.Fatal("revoked_at is NULL after revoke")
	}
	return *revokedAt
}

func countAuthDeliveryJournal(t *testing.T, h *testkit.Harness, consumerID string) int {
	t.Helper()

	var count int
	if err := h.Pool.QueryRow(context.Background(), `
		SELECT count(*)
		FROM observer.observer_delivery_mutations m
		JOIN observer.observer_deliveries d ON d.delivery_id = m.delivery_id
		WHERE d.consumer_id = $1`, consumerID).Scan(&count); err != nil {
		t.Fatalf("count the delivery journal: %v", err)
	}
	return count
}

func insertAuthDelivery(t *testing.T, h *testkit.Harness, deliveryID string, eventID uuid.UUID,
	consumerID, status string) int64 {

	t.Helper()

	var cursor int64
	if err := h.Pool.QueryRow(context.Background(), `
		INSERT INTO observer.observer_deliveries
			(delivery_id, delivery_cursor, event_id, consumer_id, status,
			 delivered_at, acked_at)
		VALUES ($1, nextval('observer.observer_delivery_mutations_mutation_seq_seq'), $2, $3, $4,
		        CASE WHEN $4 IN ('delivered', 'acked') THEN now() END,
		        CASE WHEN $4 = 'acked' THEN now() END)
		RETURNING delivery_cursor`,
		deliveryID, eventID.String(), consumerID, status).Scan(&cursor); err != nil {
		t.Fatalf("insert delivery %s: %v", deliveryID, err)
	}
	if _, err := h.Pool.Exec(context.Background(), `
		INSERT INTO observer.observer_delivery_mutations (mutation_seq, delivery_id, mutation)
		VALUES ($1, $2, 'create')`, cursor, deliveryID); err != nil {
		t.Fatalf("insert the create journal of %s: %v", deliveryID, err)
	}
	return cursor
}

func assertAuthDeliveryStatus(t *testing.T, h *testkit.Harness, deliveryID, want string) {
	t.Helper()

	var status string
	if err := h.Pool.QueryRow(context.Background(), `
		SELECT status FROM observer.observer_deliveries WHERE delivery_id = $1`,
		deliveryID).Scan(&status); err != nil {
		t.Fatalf("read %s: %v", deliveryID, err)
	}
	if status != want {
		t.Fatalf("%s status = %q, want %q", deliveryID, status, want)
	}
}
