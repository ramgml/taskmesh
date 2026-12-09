-- Observer storage schema (OBS-SPEC-001 STORE-001…STORE-023).
--
-- The schema is created by the migrator role (deploy step provisions the two
-- observer roles, OBS-013a); the migration never creates a role. The runtime
-- role receives explicit table and sequence grants at the end of this
-- migration.
--
-- Cursors are stored as bigint sequence values and become opaque strings in
-- the API layer:
--
--   * observer_events.event_cursor  -> evt1_... (API layer);
--   * observer_deliveries.delivery_cursor -> dlv1_... (API layer). The value is
--     the mutation_seq of the last real delivery mutation (STORE-023), so the
--     column has no default of its own: the writer pre-allocates the next
--     mutation_seq and uses it for the delivery row and the journal row.
--   * observer_state.read_cursor -> src1_... (observer internal);
--   * source_cursor is already opaque text.

-- +goose Up
-- +goose StatementBegin

CREATE SCHEMA IF NOT EXISTS observer;

-- STORE-001: consumers and bearer token hashes.
CREATE TABLE observer.observer_consumers (
    consumer_id text PRIMARY KEY,
    display_name text NOT NULL,
    token_hash text NOT NULL,
    token_prefix text,
    project_allowlist uuid[] NOT NULL DEFAULT '{}',
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);

-- STORE-002: one subscription per (consumer, project), no retroactive
-- backfill (STORE-002a).
CREATE TABLE observer.observer_subscriptions (
    subscription_id text PRIMARY KEY,
    consumer_id text NOT NULL REFERENCES observer.observer_consumers (consumer_id),
    project_id uuid NOT NULL,
    event_types text[] NOT NULL,
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT observer_subscriptions_consumer_project_key UNIQUE (consumer_id, project_id),
    CONSTRAINT observer_subscriptions_event_types_check CHECK (
        event_types <@ ARRAY['review_ready', 'failed', 'blocked', 'cancelled', 'done']::text[]
    )
);

-- STORE-003: normalized events. The only event uniqueness is event_key;
-- attempts, source_cursor, task_updated_at and the observer timestamps are
-- technical metadata and never take part in a key.
CREATE TABLE observer.observer_events (
    event_id uuid PRIMARY KEY,
    event_cursor bigserial NOT NULL UNIQUE,
    event_key text NOT NULL UNIQUE,
    event_type text NOT NULL,
    project_id uuid NOT NULL,
    project_name text NOT NULL,
    task_id uuid NOT NULL,
    task_title text NOT NULL,
    status text NOT NULL,
    run_task_revision integer,
    run_id uuid,
    attempt integer,
    source_cursor text NOT NULL,
    base_commit text,
    head_commit text,
    result_ref text,
    -- Only EVT-001 fields are allowed inside this JSON document (EVT-009).
    payload jsonb,
    superseded_at timestamptz,
    superseded_reason text,
    task_updated_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT observer_events_event_type_check CHECK (
        event_type IN ('review_ready', 'failed', 'blocked', 'cancelled', 'done')
    ),
    CONSTRAINT observer_events_status_check CHECK (
        status IN ('review', 'failed', 'blocked', 'cancelled', 'done')
    )
);

-- STORE-004: deliveries. delivery_cursor is the mutation_seq of the last real
-- mutation. The column has no DEFAULT and no sequence of its own: the writer
-- must take nextval of the sequence owned by
-- observer_delivery_mutations.mutation_seq
-- (observer.observer_delivery_mutations_mutation_seq_seq) and use that value for
-- the delivery row and the journal row in the same transaction (STORE-023). A
-- delivery row whose cursor differs from its last mutation_seq is a writer bug,
-- not a database default.
CREATE TABLE observer.observer_deliveries (
    delivery_id text PRIMARY KEY,
    delivery_cursor bigint NOT NULL UNIQUE,
    event_id uuid NOT NULL REFERENCES observer.observer_events (event_id),
    consumer_id text NOT NULL REFERENCES observer.observer_consumers (consumer_id),
    status text NOT NULL DEFAULT 'pending',
    created_at timestamptz NOT NULL DEFAULT now(),
    delivered_at timestamptz,
    acked_at timestamptz,
    expired_at timestamptz,
    superseded_at timestamptz,
    superseded_reason text,
    archived_at timestamptz,
    CONSTRAINT observer_deliveries_event_consumer_key UNIQUE (event_id, consumer_id),
    CONSTRAINT observer_deliveries_status_check CHECK (
        status IN ('pending', 'delivered', 'acked', 'expired')
    )
);

CREATE INDEX observer_deliveries_consumer_cursor_idx
    ON observer.observer_deliveries (consumer_id, delivery_cursor);
CREATE INDEX observer_deliveries_consumer_status_cursor_idx
    ON observer.observer_deliveries (consumer_id, status, delivery_cursor);

-- STORE-005: dispatch claims. One active claim per result_key (STORE-012);
-- event_id and delivery_id are claim inputs, not the result identity.
CREATE TABLE observer.observer_dispatch_claims (
    claim_id text PRIMARY KEY,
    delivery_id text REFERENCES observer.observer_deliveries (delivery_id),
    event_id uuid NOT NULL REFERENCES observer.observer_events (event_id),
    consumer_id text NOT NULL REFERENCES observer.observer_consumers (consumer_id),
    result_key text NOT NULL,
    task_id uuid NOT NULL,
    run_id uuid NOT NULL,
    run_task_revision integer NOT NULL,
    head_commit text,
    status text NOT NULL,
    lease_expires_at timestamptz NOT NULL,
    claim_token bigint NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    released_at timestamptz,
    completed_at timestamptz,
    CONSTRAINT observer_dispatch_claims_status_check CHECK (
        status IN ('active', 'released', 'completed', 'expired')
    )
);

CREATE UNIQUE INDEX observer_dispatch_claims_active_result_key_idx
    ON observer.observer_dispatch_claims (result_key)
    WHERE status = 'active';

-- STORE-006: append-only audit of consumer operations. No tokens, prompts or
-- diffs; only the request key hash and the result.
CREATE TABLE observer.observer_audit (
    audit_id bigserial PRIMARY KEY,
    consumer_id text NOT NULL,
    operation text NOT NULL,
    delivery_id text,
    claim_id text,
    request_key_hash text NOT NULL,
    result text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT observer_audit_operation_check CHECK (
        operation IN ('ack', 'claim', 'heartbeat', 'release', 'complete')
    )
);

-- STORE-015: idempotency records are never deleted by TTL or maintenance.
CREATE TABLE observer.observer_idempotency (
    consumer_id text NOT NULL,
    operation text NOT NULL,
    request_key text NOT NULL,
    fingerprint text NOT NULL,
    response jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (consumer_id, operation, request_key),
    CONSTRAINT observer_idempotency_operation_check CHECK (
        operation IN ('ack', 'claim', 'heartbeat', 'release', 'complete')
    )
);

-- STORE-016: monotonic claim token per result_key.
CREATE TABLE observer.observer_claim_tokens (
    result_key text PRIMARY KEY,
    last_token bigint NOT NULL DEFAULT 0,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- STORE-019: the single durable read cursor of the observer.
CREATE TABLE observer.observer_state (
    id smallint PRIMARY KEY,
    read_cursor bigint,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT observer_state_singleton_check CHECK (id = 1)
);

-- STORE-020: materialized snapshot versions, owned by exactly one consumer.
CREATE TABLE observer.observer_snapshots (
    snapshot_version bigserial PRIMARY KEY,
    consumer_id text NOT NULL REFERENCES observer.observer_consumers (consumer_id),
    filter_key text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);

-- STORE-021: metadata-only materialized rows of a snapshot version.
CREATE TABLE observer.observer_snapshot_items (
    snapshot_version bigint NOT NULL REFERENCES observer.observer_snapshots (snapshot_version) ON DELETE CASCADE,
    task_id uuid NOT NULL,
    project_id uuid NOT NULL,
    updated_at timestamptz NOT NULL,
    payload jsonb NOT NULL,
    PRIMARY KEY (snapshot_version, task_id)
);

CREATE INDEX observer_snapshot_items_version_updated_task_idx
    ON observer.observer_snapshot_items (snapshot_version, updated_at, task_id);

-- STORE-023: immutable append-only journal of real delivery mutations.
CREATE TABLE observer.observer_delivery_mutations (
    mutation_seq bigserial PRIMARY KEY,
    delivery_id text NOT NULL REFERENCES observer.observer_deliveries (delivery_id),
    mutation text NOT NULL,
    superseded_at timestamptz,
    changed_at timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT observer_delivery_mutations_mutation_check CHECK (
        mutation IN ('create', 'ack', 'supersede', 'expired')
    )
);

CREATE INDEX observer_delivery_mutations_delivery_seq_idx
    ON observer.observer_delivery_mutations (delivery_id, mutation_seq DESC);
CREATE INDEX observer_delivery_mutations_seq_idx
    ON observer.observer_delivery_mutations (mutation_seq);

-- Grants for the runtime role (OBS-012b, OBS-013a). The role is provisioned by
-- the deploy step; the migration stays safe when it does not exist yet.
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'taskmesh_observer') THEN
        RETURN;
    END IF;

    GRANT USAGE ON SCHEMA observer TO taskmesh_observer;

    -- Explicit read list (OBS-012b/OBS-013): the 12 observer tables plus the
    -- goose version table, which the runtime needs for CheckVersion on
    -- startup.
    GRANT SELECT ON
        observer.observer_consumers,
        observer.observer_subscriptions,
        observer.observer_events,
        observer.observer_deliveries,
        observer.observer_dispatch_claims,
        observer.observer_audit,
        observer.observer_idempotency,
        observer.observer_claim_tokens,
        observer.observer_state,
        observer.observer_snapshots,
        observer.observer_snapshot_items,
        observer.observer_delivery_mutations,
        observer.goose_observer_version
        TO taskmesh_observer;

    -- State the runtime rewrites in place.
    GRANT INSERT, UPDATE ON
        observer.observer_consumers,
        observer.observer_subscriptions,
        observer.observer_events,
        observer.observer_deliveries,
        observer.observer_dispatch_claims,
        observer.observer_claim_tokens,
        observer.observer_state,
        observer.observer_snapshots,
        observer.observer_snapshot_items
        TO taskmesh_observer;

    -- Audit and idempotency are append-only (STORE-006, STORE-015): INSERT
    -- only, no UPDATE and no DELETE.
    GRANT INSERT ON
        observer.observer_audit,
        observer.observer_idempotency
        TO taskmesh_observer;

    -- The journal is append-only too: SELECT is in the explicit list above,
    -- INSERT is explicit, UPDATE and DELETE are not granted.
    GRANT INSERT ON observer.observer_delivery_mutations TO taskmesh_observer;

    -- Retention deletes only these rows; events and journal never go away.
    GRANT DELETE ON
        observer.observer_subscriptions,
        observer.observer_snapshots,
        observer.observer_snapshot_items
        TO taskmesh_observer;

    -- Sequences of event_cursor, delivery mutations and snapshot_version.
    GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA observer TO taskmesh_observer;
END
$$;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- Drop only the objects created by this migration, in reverse order. The
-- observer schema and the goose version table stay in place: goose deletes its
-- version row after this statement, and a later Up must find both. Dropping
-- the schema here would break goose down/up forever.
DROP TABLE IF EXISTS observer.observer_delivery_mutations;
DROP TABLE IF EXISTS observer.observer_snapshot_items;
DROP TABLE IF EXISTS observer.observer_snapshots;
DROP TABLE IF EXISTS observer.observer_state;
DROP TABLE IF EXISTS observer.observer_claim_tokens;
DROP TABLE IF EXISTS observer.observer_idempotency;
DROP TABLE IF EXISTS observer.observer_audit;
DROP TABLE IF EXISTS observer.observer_dispatch_claims;
DROP TABLE IF EXISTS observer.observer_deliveries;
DROP TABLE IF EXISTS observer.observer_events;
DROP TABLE IF EXISTS observer.observer_subscriptions;
DROP TABLE IF EXISTS observer.observer_consumers;

-- The bigserial columns of the dropped tables own their sequences; these
-- statements are a no-op for them and keep the contract explicit.
DROP SEQUENCE IF EXISTS observer.observer_delivery_mutations_mutation_seq_seq;
DROP SEQUENCE IF EXISTS observer.observer_snapshots_snapshot_version_seq;
DROP SEQUENCE IF EXISTS observer.observer_events_event_cursor_seq;
DROP SEQUENCE IF EXISTS observer.observer_audit_audit_id_seq;

-- +goose StatementEnd
