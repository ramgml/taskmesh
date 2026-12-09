-- Widen run_task_revision to bigint.
--
-- TaskMesh stores task_runs.task_revision as bigint, and the value is part of
-- event_key. An integer column would make a stored event_key disagree with its
-- stored run_task_revision above 2^31-1, so both observer columns follow the
-- TaskMesh type.

-- +goose Up
ALTER TABLE observer.observer_events
    ALTER COLUMN run_task_revision TYPE bigint;

ALTER TABLE observer.observer_dispatch_claims
    ALTER COLUMN run_task_revision TYPE bigint;

-- +goose Down
-- Narrowing back to integer is possible only on data that fits in int32:
-- PostgreSQL aborts the statement with "integer out of range" instead of
-- truncating a larger value, so a lossy Down never succeeds silently.
ALTER TABLE observer.observer_events
    ALTER COLUMN run_task_revision TYPE integer;

ALTER TABLE observer.observer_dispatch_claims
    ALTER COLUMN run_task_revision TYPE integer;
