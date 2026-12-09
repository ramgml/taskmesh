package auth

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// AllowedEventTypes is the closed set of observer event types (STORE-002).
var AllowedEventTypes = []string{"review_ready", "failed", "blocked", "cancelled", "done"}

// DefaultEventTypes is the default subscription set. "done" stays opt-in
// (OBS-IMP-005); the default covers the actionable review outcomes.
var DefaultEventTypes = []string{"review_ready", "failed", "blocked", "cancelled"}

// Consumer is an observer API consumer (STORE-001).
type Consumer struct {
	ID               string
	DisplayName      string
	TokenPrefix      string
	ProjectAllowlist []uuid.UUID
	Enabled          bool
	RevokedAt        *time.Time
	CreatedAt        time.Time
	UpdatedAt        time.Time
}

// HasProject reports whether the consumer's allowlist contains the project.
func (c Consumer) HasProject(projectID uuid.UUID) bool {
	for _, allowed := range c.ProjectAllowlist {
		if allowed == projectID {
			return true
		}
	}
	return false
}

// Subscription binds a consumer to one project and a set of event types
// (STORE-002).
type Subscription struct {
	ID         string
	ConsumerID string
	ProjectID  uuid.UUID
	EventTypes []string
	Enabled    bool
	CreatedAt  time.Time
	UpdatedAt  time.Time
}

// SubscriptionOptions describes one subscription of a bootstrap call.
type SubscriptionOptions struct {
	ProjectID  uuid.UUID
	EventTypes []string
}

// BootstrapOptions describes a consumer to create.
type BootstrapOptions struct {
	// ConsumerID is optional; a random identifier is generated when empty.
	ConsumerID  string
	DisplayName string
	// Projects is the required explicit project allowlist (OBSSEC-003).
	Projects []uuid.UUID
	// Subscriptions MUST be a subset of Projects.
	Subscriptions []SubscriptionOptions
}

// BootstrapResult carries the created consumer and the one-time raw token.
type BootstrapResult struct {
	Consumer      Consumer
	Subscriptions []Subscription
	// Token is the raw bearer token. It is returned exactly once and is not
	// stored anywhere (DEP-OBS-013).
	Token string
}

// Store implements the observer consumer store on PostgreSQL.
type Store struct {
	pool   *pgxpool.Pool
	logger *slog.Logger
	issuer TokenIssuer
}

// NewStore creates an auth store on the given pool.
func NewStore(pool *pgxpool.Pool) *Store {
	return &Store{pool: pool, issuer: DefaultTokenIssuer()}
}

// WithLogger attaches the audit logger. The logger receives consumer_id,
// operation and result only; token values are never passed to it.
func (s *Store) WithLogger(logger *slog.Logger) *Store {
	s.logger = logger
	return s
}

// Authenticate returns the consumer owning the raw bearer token.
//
// The consumer_id is derived only from the token (OBS-017). A missing token,
// a token without a matching hash, a disabled consumer and a revoked consumer
// are all rejected.
func (s *Store) Authenticate(ctx context.Context, rawToken string) (Consumer, error) {
	if strings.TrimSpace(rawToken) == "" {
		return Consumer{}, ErrInvalidToken
	}

	hash := HashToken(rawToken)
	row := s.pool.QueryRow(ctx, `
		SELECT consumer_id, display_name, token_hash, COALESCE(token_prefix, ''),
		       project_allowlist::text[], enabled, revoked_at, created_at, updated_at
		FROM observer.observer_consumers
		WHERE token_hash = $1`, hash)

	consumer, storedHash, err := scanConsumer(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Consumer{}, ErrInvalidToken
	}
	if err != nil {
		return Consumer{}, fmt.Errorf("observer auth: authenticate: %w", err)
	}
	// The row is found through the unique token_hash index, so PostgreSQL
	// already compared the hashes. The token carries 256 bits of entropy,
	// which makes the hash unguessable; TokensEqual re-checks the returned
	// value in constant time as a cheap extra guard.
	if !TokensEqual(storedHash, hash) {
		return Consumer{}, ErrInvalidToken
	}
	if !consumer.Enabled || consumer.RevokedAt != nil {
		return Consumer{}, ErrRevoked
	}
	return consumer, nil
}

// Bootstrap creates a consumer, its project allowlist and its subscriptions
// in one transaction and returns the raw token once.
func (s *Store) Bootstrap(ctx context.Context, opts BootstrapOptions) (BootstrapResult, error) {
	displayName := strings.TrimSpace(opts.DisplayName)
	if displayName == "" {
		return BootstrapResult{}, fmt.Errorf("%w: display name must not be empty", ErrInvalidRequest)
	}

	projects, err := uniqueProjects(opts.Projects)
	if err != nil {
		return BootstrapResult{}, err
	}
	if len(projects) == 0 {
		return BootstrapResult{}, fmt.Errorf("%w: project allowlist must not be empty", ErrInvalidRequest)
	}

	subscriptions, err := normalizeSubscriptions(opts.Subscriptions, projects)
	if err != nil {
		return BootstrapResult{}, err
	}

	consumerID := strings.TrimSpace(opts.ConsumerID)
	if consumerID == "" {
		consumerID = "cns_" + uuid.NewString()
	}

	token, hash, prefix, err := s.issuer.Generate()
	if err != nil {
		return BootstrapResult{}, err
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return BootstrapResult{}, fmt.Errorf("observer auth: begin bootstrap: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `
		INSERT INTO observer.observer_consumers
			(consumer_id, display_name, token_hash, token_prefix, project_allowlist, enabled)
		VALUES ($1, $2, $3, $4, $5::uuid[], true)`,
		consumerID, displayName, hash, prefix, projectStrings(projects)); err != nil {
		return BootstrapResult{}, fmt.Errorf("observer auth: create consumer: %w", err)
	}

	created := make([]Subscription, 0, len(subscriptions))
	for _, subscription := range subscriptions {
		id := "sub_" + uuid.NewString()
		var result Subscription
		var projectID string
		err := tx.QueryRow(ctx, `
			INSERT INTO observer.observer_subscriptions
				(subscription_id, consumer_id, project_id, event_types, enabled)
			VALUES ($1, $2, $3::uuid, $4::text[], true)
			RETURNING subscription_id, consumer_id, project_id::text, event_types, enabled,
			          created_at, updated_at`,
			id, consumerID, subscription.ProjectID.String(), subscription.EventTypes).
			Scan(&result.ID, &result.ConsumerID, &projectID, &result.EventTypes,
				&result.Enabled, &result.CreatedAt, &result.UpdatedAt)
		if err != nil {
			return BootstrapResult{}, fmt.Errorf("observer auth: create subscription: %w", err)
		}
		parsed, err := uuid.Parse(projectID)
		if err != nil {
			return BootstrapResult{}, fmt.Errorf("observer auth: parse project id: %w", err)
		}
		result.ProjectID = parsed
		created = append(created, result)
	}

	if err := s.audit(ctx, tx, consumerID, "bootstrap", "created",
		auditHash(consumerID, displayName, projectAllowlistKey(projects),
			subscriptionsKey(subscriptions))); err != nil {
		return BootstrapResult{}, err
	}

	if err := tx.Commit(ctx); err != nil {
		return BootstrapResult{}, fmt.Errorf("observer auth: commit bootstrap: %w", err)
	}

	s.logAudit(ctx, consumerID, "bootstrap", "created")

	return BootstrapResult{
		Consumer: Consumer{
			ID:               consumerID,
			DisplayName:      displayName,
			TokenPrefix:      prefix,
			ProjectAllowlist: projects,
			Enabled:          true,
		},
		Subscriptions: created,
		Token:         token,
	}, nil
}

// RotateToken issues a new token and invalidates the previous one atomically.
func (s *Store) RotateToken(ctx context.Context, consumerID string) (string, error) {
	consumerID = strings.TrimSpace(consumerID)
	if consumerID == "" {
		return "", fmt.Errorf("%w: consumer id must not be empty", ErrInvalidRequest)
	}

	token, hash, prefix, err := s.issuer.Generate()
	if err != nil {
		return "", err
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return "", fmt.Errorf("observer auth: begin rotate token: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE observer.observer_consumers
		SET token_hash = $2, token_prefix = $3, updated_at = now()
		WHERE consumer_id = $1`, consumerID, hash, prefix)
	if err != nil {
		return "", fmt.Errorf("observer auth: rotate token: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return "", ErrNotFound
	}

	if err := s.audit(ctx, tx, consumerID, "rotate_token", "rotated",
		auditHash(consumerID)); err != nil {
		return "", err
	}

	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("observer auth: commit rotate token: %w", err)
	}

	s.logAudit(ctx, consumerID, "rotate_token", "rotated")
	return token, nil
}

// Revoke disables the consumer, revokes its token and expires its pending and
// delivered deliveries in one transaction (DEP-OBS-012, R5).
func (s *Store) Revoke(ctx context.Context, consumerID string) (int, error) {
	consumerID = strings.TrimSpace(consumerID)
	if consumerID == "" {
		return 0, fmt.Errorf("%w: consumer id must not be empty", ErrInvalidRequest)
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return 0, fmt.Errorf("observer auth: begin revoke: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	tag, err := tx.Exec(ctx, `
		UPDATE observer.observer_consumers
		SET enabled = false, revoked_at = COALESCE(revoked_at, now()), updated_at = now()
		WHERE consumer_id = $1`, consumerID)
	if err != nil {
		return 0, fmt.Errorf("observer auth: revoke consumer: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return 0, ErrNotFound
	}

	expired, err := expireDeliveries(ctx, tx, consumerID, nil)
	if err != nil {
		return 0, err
	}

	if err := s.audit(ctx, tx, consumerID, "revoke", "revoked",
		auditHash(consumerID)); err != nil {
		return 0, err
	}

	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("observer auth: commit revoke: %w", err)
	}

	s.logAudit(ctx, consumerID, "revoke", "revoked")
	return expired, nil
}

// AddProject adds a project to the explicit allowlist of a consumer.
func (s *Store) AddProject(ctx context.Context, consumerID string, projectID uuid.UUID) error {
	consumerID = strings.TrimSpace(consumerID)
	if consumerID == "" {
		return fmt.Errorf("%w: consumer id must not be empty", ErrInvalidRequest)
	}
	if projectID == uuid.Nil {
		return fmt.Errorf("%w: project id must be a UUID", ErrInvalidRequest)
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("observer auth: begin allowlist add: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	allowlist, err := lockAllowlist(ctx, tx, consumerID)
	if err != nil {
		return err
	}
	if !containsProject(allowlist, projectID) {
		if _, err := tx.Exec(ctx, `
			UPDATE observer.observer_consumers
			SET project_allowlist = array_append(project_allowlist, $2::uuid), updated_at = now()
			WHERE consumer_id = $1`, consumerID, projectID.String()); err != nil {
			return fmt.Errorf("observer auth: add project: %w", err)
		}
	}

	if err := s.audit(ctx, tx, consumerID, "allowlist", "added",
		auditHash(consumerID, projectID.String())); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("observer auth: commit allowlist add: %w", err)
	}
	s.logAudit(ctx, consumerID, "allowlist", "added")
	return nil
}

// RemoveProject removes a project from the allowlist, removes the matching
// subscription and expires the deliveries of that project in one transaction.
//
// The explicit allowlist MUST stay non-empty (OBSSEC-003).
func (s *Store) RemoveProject(ctx context.Context, consumerID string, projectID uuid.UUID) error {
	consumerID = strings.TrimSpace(consumerID)
	if consumerID == "" {
		return fmt.Errorf("%w: consumer id must not be empty", ErrInvalidRequest)
	}
	if projectID == uuid.Nil {
		return fmt.Errorf("%w: project id must be a UUID", ErrInvalidRequest)
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("observer auth: begin allowlist remove: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	allowlist, err := lockAllowlist(ctx, tx, consumerID)
	if err != nil {
		return err
	}
	if !containsProject(allowlist, projectID) {
		return ErrNotFound
	}
	if len(allowlist) == 1 {
		return fmt.Errorf("%w: project allowlist must not become empty", ErrInvalidRequest)
	}

	if _, err := expireDeliveries(ctx, tx, consumerID, &projectID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		DELETE FROM observer.observer_subscriptions
		WHERE consumer_id = $1 AND project_id = $2::uuid`, consumerID, projectID.String()); err != nil {
		return fmt.Errorf("observer auth: remove subscription of the project: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE observer.observer_consumers
		SET project_allowlist = array_remove(project_allowlist, $2::uuid), updated_at = now()
		WHERE consumer_id = $1`, consumerID, projectID.String()); err != nil {
		return fmt.Errorf("observer auth: remove project: %w", err)
	}

	if err := s.audit(ctx, tx, consumerID, "allowlist", "removed",
		auditHash(consumerID, projectID.String())); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("observer auth: commit allowlist remove: %w", err)
	}
	s.logAudit(ctx, consumerID, "allowlist", "removed")
	return nil
}

// AddSubscription enables a subscription of the consumer to a project.
//
// The project MUST already be in the allowlist (STORE-002).
func (s *Store) AddSubscription(ctx context.Context, consumerID string, projectID uuid.UUID,
	eventTypes []string) error {

	consumerID = strings.TrimSpace(consumerID)
	if consumerID == "" {
		return fmt.Errorf("%w: consumer id must not be empty", ErrInvalidRequest)
	}
	if projectID == uuid.Nil {
		return fmt.Errorf("%w: project id must be a UUID", ErrInvalidRequest)
	}
	types, err := normalizeEventTypes(eventTypes)
	if err != nil {
		return err
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("observer auth: begin subscription add: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	allowlist, err := lockAllowlist(ctx, tx, consumerID)
	if err != nil {
		return err
	}
	if !containsProject(allowlist, projectID) {
		return fmt.Errorf("%w: project %s is not in the allowlist", ErrInvalidRequest, projectID)
	}

	id := "sub_" + uuid.NewString()
	if _, err := tx.Exec(ctx, `
		INSERT INTO observer.observer_subscriptions
			(subscription_id, consumer_id, project_id, event_types, enabled)
		VALUES ($1, $2, $3::uuid, $4::text[], true)
		ON CONFLICT (consumer_id, project_id) DO UPDATE
		SET event_types = EXCLUDED.event_types, enabled = true, updated_at = now()`,
		id, consumerID, projectID.String(), types); err != nil {
		return fmt.Errorf("observer auth: add subscription: %w", err)
	}

	// Narrowing the event set must expire the deliveries of the removed
	// types, otherwise the consumer keeps receiving events it no longer
	// subscribes to (R5).
	if _, err := expireDeliveriesExceptTypes(ctx, tx, consumerID, projectID, types); err != nil {
		return err
	}

	if err := s.audit(ctx, tx, consumerID, "subscription", "added",
		auditHash(consumerID, projectID.String(), strings.Join(types, ","))); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("observer auth: commit subscription add: %w", err)
	}
	s.logAudit(ctx, consumerID, "subscription", "added")
	return nil
}

// RemoveSubscription deletes the subscription of the consumer to the project
// and expires the deliveries of that project in one transaction.
func (s *Store) RemoveSubscription(ctx context.Context, consumerID string, projectID uuid.UUID) error {
	consumerID = strings.TrimSpace(consumerID)
	if consumerID == "" {
		return fmt.Errorf("%w: consumer id must not be empty", ErrInvalidRequest)
	}
	if projectID == uuid.Nil {
		return fmt.Errorf("%w: project id must be a UUID", ErrInvalidRequest)
	}

	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{})
	if err != nil {
		return fmt.Errorf("observer auth: begin subscription remove: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := lockAllowlist(ctx, tx, consumerID); err != nil {
		return err
	}

	if _, err := expireDeliveries(ctx, tx, consumerID, &projectID); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `
		DELETE FROM observer.observer_subscriptions
		WHERE consumer_id = $1 AND project_id = $2::uuid`, consumerID, projectID.String())
	if err != nil {
		return fmt.Errorf("observer auth: remove subscription: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return ErrNotFound
	}

	if err := s.audit(ctx, tx, consumerID, "subscription", "removed",
		auditHash(consumerID, projectID.String())); err != nil {
		return err
	}

	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("observer auth: commit subscription remove: %w", err)
	}
	s.logAudit(ctx, consumerID, "subscription", "removed")
	return nil
}

// Subscriptions returns the subscriptions of a consumer.
func (s *Store) Subscriptions(ctx context.Context, consumerID string) ([]Subscription, error) {
	consumerID = strings.TrimSpace(consumerID)
	if consumerID == "" {
		return nil, fmt.Errorf("%w: consumer id must not be empty", ErrInvalidRequest)
	}

	var exists bool
	if err := s.pool.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM observer.observer_consumers WHERE consumer_id = $1)`,
		consumerID).Scan(&exists); err != nil {
		return nil, fmt.Errorf("observer auth: subscriptions: %w", err)
	}
	if !exists {
		return nil, ErrNotFound
	}

	rows, err := s.pool.Query(ctx, `
		SELECT subscription_id, consumer_id, project_id::text, event_types, enabled,
		       created_at, updated_at
		FROM observer.observer_subscriptions
		WHERE consumer_id = $1
		ORDER BY project_id`, consumerID)
	if err != nil {
		return nil, fmt.Errorf("observer auth: subscriptions: %w", err)
	}
	defer rows.Close()

	out := make([]Subscription, 0)
	for rows.Next() {
		var item Subscription
		var projectID string
		if err := rows.Scan(&item.ID, &item.ConsumerID, &projectID, &item.EventTypes,
			&item.Enabled, &item.CreatedAt, &item.UpdatedAt); err != nil {
			return nil, fmt.Errorf("observer auth: scan subscription: %w", err)
		}
		parsed, err := uuid.Parse(projectID)
		if err != nil {
			return nil, fmt.Errorf("observer auth: parse project id: %w", err)
		}
		item.ProjectID = parsed
		out = append(out, item)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("observer auth: iterate subscriptions: %w", err)
	}
	return out, nil
}

// audit appends a durable administrative audit record inside the transaction
// of the operation itself, so the record commits or rolls back with it.
//
// requestKeyHash is the SHA-256 hex digest of the canonical, token-free
// parameter string of the operation. It is empty when the operation has no
// parameters to hash.
func (s *Store) audit(ctx context.Context, tx pgx.Tx, consumerID, operation, result,
	requestKeyHash string) error {

	if _, err := tx.Exec(ctx, `
		INSERT INTO observer.observer_audit
			(consumer_id, operation, request_key_hash, result)
		VALUES ($1, $2, $3, $4)`,
		consumerID, operation, requestKeyHash, result); err != nil {
		return fmt.Errorf("observer auth: write the audit record: %w", err)
	}
	return nil
}

// logAudit writes the structured, redacted log line of an administrative
// operation. The durable record is written by audit in the operation
// transaction; the log is a second, non-authoritative channel. Token values
// are never passed here.
func (s *Store) logAudit(ctx context.Context, consumerID, operation, result string) {
	if s.logger == nil {
		return
	}
	s.logger.InfoContext(ctx, "observer admin operation",
		slog.String("consumer_id", consumerID),
		slog.String("operation", operation),
		slog.String("result", result))
}

// auditHash builds the token-free request key hash of an admin operation.
func auditHash(parts ...string) string {
	if len(parts) == 0 {
		return ""
	}
	canonical := make([]string, 0, len(parts))
	for _, part := range parts {
		canonical = append(canonical, strings.TrimSpace(part))
	}
	sum := sha256.Sum256([]byte(strings.Join(canonical, "|")))
	return hex.EncodeToString(sum[:])
}

// projectAllowlistKey renders the allowlist as a stable, order-independent
// parameter of the bootstrap audit hash.
func projectAllowlistKey(projects []uuid.UUID) string {
	values := make([]string, 0, len(projects))
	for _, project := range projects {
		values = append(values, project.String())
	}
	sort.Strings(values)
	return strings.Join(values, ",")
}

// subscriptionsKey renders the bootstrap subscriptions as a stable,
// order-independent parameter of the audit hash.
func subscriptionsKey(subscriptions []SubscriptionOptions) string {
	lines := make([]string, 0, len(subscriptions))
	for _, subscription := range subscriptions {
		types := append([]string(nil), subscription.EventTypes...)
		sort.Strings(types)
		lines = append(lines, subscription.ProjectID.String()+":"+strings.Join(types, ","))
	}
	sort.Strings(lines)
	return strings.Join(lines, ";")
}

// expireDeliveries moves the pending and delivered deliveries of a consumer
// (optionally of one project) to expired.
//
// For every delivery it takes the next mutation_seq, writes that value as the
// new delivery_cursor and then appends the journal row, all inside the
// caller's transaction (STORE-004, STORE-023, R5).
func expireDeliveries(ctx context.Context, tx pgx.Tx, consumerID string,
	projectID *uuid.UUID) (int, error) {

	return expireDeliveriesWithFilter(ctx, tx, consumerID, projectID, nil)
}

// expireDeliveriesExceptTypes expires the pending and delivered deliveries of
// one project whose event type is no longer part of the subscription. It is
// used when AddSubscription narrows the event set (R5).
func expireDeliveriesExceptTypes(ctx context.Context, tx pgx.Tx, consumerID string,
	projectID uuid.UUID, keepEventTypes []string) (int, error) {

	return expireDeliveriesWithFilter(ctx, tx, consumerID, &projectID, keepEventTypes)
}

// expireDeliveriesWithFilter is the shared implementation of the delivery
// expiry rules. A non-nil projectID limits the scope to one project; a non-nil
// keepEventTypes keeps the deliveries of those event types active and expires
// the rest.
func expireDeliveriesWithFilter(ctx context.Context, tx pgx.Tx, consumerID string,
	projectID *uuid.UUID, keepEventTypes []string) (int, error) {

	query := `
		SELECT d.delivery_id
		FROM observer.observer_deliveries d
		JOIN observer.observer_events e ON e.event_id = d.event_id
		WHERE d.consumer_id = $1 AND d.status IN ('pending', 'delivered')`
	args := []any{consumerID}
	if projectID != nil {
		args = append(args, projectID.String())
		query += fmt.Sprintf(` AND e.project_id = $%d::uuid`, len(args))
	}
	if keepEventTypes != nil {
		args = append(args, keepEventTypes)
		query += fmt.Sprintf(` AND NOT (e.event_type = ANY($%d::text[]))`, len(args))
	}
	query += ` ORDER BY d.delivery_id FOR UPDATE OF d`

	rows, err := tx.Query(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("observer auth: select deliveries to expire: %w", err)
	}
	ids := make([]string, 0)
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, fmt.Errorf("observer auth: scan delivery to expire: %w", err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, fmt.Errorf("observer auth: iterate deliveries to expire: %w", err)
	}
	rows.Close()

	for _, id := range ids {
		var seq int64
		if err := tx.QueryRow(ctx,
			`SELECT nextval('observer.observer_delivery_mutations_mutation_seq_seq')`).
			Scan(&seq); err != nil {
			return 0, fmt.Errorf("observer auth: allocate delivery mutation: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			UPDATE observer.observer_deliveries
			SET status = 'expired', expired_at = now(), delivery_cursor = $2
			WHERE delivery_id = $1 AND status IN ('pending', 'delivered')`, id, seq); err != nil {
			return 0, fmt.Errorf("observer auth: expire delivery: %w", err)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO observer.observer_delivery_mutations (mutation_seq, delivery_id, mutation)
			VALUES ($1, $2, 'expired')`, seq, id); err != nil {
			return 0, fmt.Errorf("observer auth: journal the expired delivery: %w", err)
		}
	}
	return len(ids), nil
}

// lockAllowlist locks the consumer row and returns its current allowlist.
func lockAllowlist(ctx context.Context, tx pgx.Tx, consumerID string) ([]uuid.UUID, error) {
	var raw []string
	err := tx.QueryRow(ctx, `
		SELECT project_allowlist::text[]
		FROM observer.observer_consumers
		WHERE consumer_id = $1
		FOR UPDATE`, consumerID).Scan(&raw)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("observer auth: lock the consumer: %w", err)
	}
	return parseProjects(raw)
}

func scanConsumer(row pgx.Row) (Consumer, string, error) {
	var consumer Consumer
	var rawAllowlist []string
	var storedHash string
	if err := row.Scan(&consumer.ID, &consumer.DisplayName, &storedHash, &consumer.TokenPrefix,
		&rawAllowlist, &consumer.Enabled, &consumer.RevokedAt, &consumer.CreatedAt,
		&consumer.UpdatedAt); err != nil {
		return Consumer{}, "", err
	}
	allowlist, err := parseProjects(rawAllowlist)
	if err != nil {
		return Consumer{}, "", err
	}
	consumer.ProjectAllowlist = allowlist
	return consumer, storedHash, nil
}

func parseProjects(raw []string) ([]uuid.UUID, error) {
	out := make([]uuid.UUID, 0, len(raw))
	for _, value := range raw {
		parsed, err := uuid.Parse(value)
		if err != nil {
			return nil, fmt.Errorf("observer auth: parse project id %q: %w", value, err)
		}
		out = append(out, parsed)
	}
	return out, nil
}

func uniqueProjects(projects []uuid.UUID) ([]uuid.UUID, error) {
	out := make([]uuid.UUID, 0, len(projects))
	seen := make(map[uuid.UUID]bool, len(projects))
	for _, project := range projects {
		if project == uuid.Nil {
			return nil, fmt.Errorf("%w: project id must be a UUID", ErrInvalidRequest)
		}
		if seen[project] {
			continue
		}
		seen[project] = true
		out = append(out, project)
	}
	return out, nil
}

func projectStrings(projects []uuid.UUID) []string {
	out := make([]string, 0, len(projects))
	for _, project := range projects {
		out = append(out, project.String())
	}
	return out
}

func containsProject(projects []uuid.UUID, projectID uuid.UUID) bool {
	for _, project := range projects {
		if project == projectID {
			return true
		}
	}
	return false
}

func normalizeSubscriptions(subscriptions []SubscriptionOptions,
	projects []uuid.UUID) ([]SubscriptionOptions, error) {

	out := make([]SubscriptionOptions, 0, len(subscriptions))
	seen := make(map[uuid.UUID]bool, len(subscriptions))
	for _, subscription := range subscriptions {
		if subscription.ProjectID == uuid.Nil {
			return nil, fmt.Errorf("%w: subscription project id must be a UUID", ErrInvalidRequest)
		}
		if !containsProject(projects, subscription.ProjectID) {
			return nil, fmt.Errorf("%w: subscription project %s is not in the allowlist",
				ErrInvalidRequest, subscription.ProjectID)
		}
		if seen[subscription.ProjectID] {
			return nil, fmt.Errorf("%w: duplicate subscription for project %s",
				ErrInvalidRequest, subscription.ProjectID)
		}
		seen[subscription.ProjectID] = true

		types, err := normalizeEventTypes(subscription.EventTypes)
		if err != nil {
			return nil, err
		}
		out = append(out, SubscriptionOptions{ProjectID: subscription.ProjectID, EventTypes: types})
	}
	return out, nil
}

// normalizeEventTypes validates and de-duplicates a subscription event set.
func normalizeEventTypes(eventTypes []string) ([]string, error) {
	if len(eventTypes) == 0 {
		return nil, fmt.Errorf("%w: subscription event types must not be empty", ErrInvalidRequest)
	}
	allowed := make(map[string]bool, len(AllowedEventTypes))
	for _, eventType := range AllowedEventTypes {
		allowed[eventType] = true
	}

	out := make([]string, 0, len(eventTypes))
	seen := make(map[string]bool, len(eventTypes))
	for _, eventType := range eventTypes {
		eventType = strings.TrimSpace(eventType)
		if eventType == "" {
			continue
		}
		if !allowed[eventType] {
			return nil, fmt.Errorf("%w: unknown event type %q", ErrInvalidRequest, eventType)
		}
		if seen[eventType] {
			continue
		}
		seen[eventType] = true
		out = append(out, eventType)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: subscription event types must not be empty", ErrInvalidRequest)
	}
	return out, nil
}
