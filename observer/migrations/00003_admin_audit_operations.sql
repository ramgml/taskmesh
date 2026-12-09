-- Allow durable audit records of administrative operations.
--
-- The initial audit CHECK constraint described only consumer delivery
-- operations (ack, claim, heartbeat, release, complete). Admin operations
-- (bootstrap, rotate_token, revoke, allowlist, subscription) need the same
-- append-only audit table, so the constraint is widened instead of routing
-- these records to the structured log only.
--
-- request_key_hash of an admin record is the SHA-256 hex digest of the
-- canonical parameter string of the operation (consumer_id plus the affected
-- project and, where present, the sorted event types). Token values are never
-- part of that string and never reach the audit table.

-- +goose Up
ALTER TABLE observer.observer_audit
    DROP CONSTRAINT observer_audit_operation_check;

ALTER TABLE observer.observer_audit
    ADD CONSTRAINT observer_audit_operation_check CHECK (
        operation IN (
            'ack', 'claim', 'heartbeat', 'release', 'complete',
            'bootstrap', 'rotate_token', 'revoke', 'allowlist', 'subscription'
        )
    );

-- +goose Down
-- The original constraint has no room for admin operations, so the Down
-- migration has to remove those rows before it can restore the narrow CHECK.
-- The audit table is append-only at runtime; the migrator owns it and may
-- delete only the records this migration made storable in the first place.
DELETE FROM observer.observer_audit
WHERE operation IN ('bootstrap', 'rotate_token', 'revoke', 'allowlist', 'subscription');

ALTER TABLE observer.observer_audit
    DROP CONSTRAINT observer_audit_operation_check;

ALTER TABLE observer.observer_audit
    ADD CONSTRAINT observer_audit_operation_check CHECK (
        operation IN ('ack', 'claim', 'heartbeat', 'release', 'complete')
    );
