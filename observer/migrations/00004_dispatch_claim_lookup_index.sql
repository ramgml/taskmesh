-- Index for the dispatch claim lookup by event (API-022a).
--
-- GET /v1/observer/dispatches?event_id=... selects the claim of one consumer
-- by the highest claim_token, so the index is (consumer_id, event_id,
-- claim_token DESC). The remaining tie-breakers (status, created_at, claim_id)
-- are applied on the small per-event claim set.
--
-- The partial unique index observer_dispatch_claims_active_result_key_idx and
-- the claim token table are created by migration 00001 and stay unchanged.

-- +goose Up
CREATE INDEX observer_dispatch_claims_consumer_event_token_idx
    ON observer.observer_dispatch_claims (consumer_id, event_id, claim_token DESC);

-- +goose Down
DROP INDEX IF EXISTS observer.observer_dispatch_claims_consumer_event_token_idx;
