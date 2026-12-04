-- Retention of staged artifact content (SPEC §25, maintenance).
--
-- The maintenance command selects the expired staged artifacts of terminal
-- runs. The partial index keeps the selection cheap without indexing the
-- finalized rows, which are never removed.

-- +goose Up
-- +goose StatementBegin

CREATE INDEX artifacts_staged_created_idx
    ON artifacts (created_at)
    WHERE state = 'staged';

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP INDEX IF EXISTS artifacts_staged_created_idx;

-- +goose StatementEnd
