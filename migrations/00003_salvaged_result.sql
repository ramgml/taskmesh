-- The work of a failed run that the runner published under the result ref of
-- the run (SPEC §26 GIT-011). The salvage is not an accepted result: it is
-- stored apart from result and error, so the run stays failed and the failure
-- budget does not change.

-- +goose Up
-- +goose StatementBegin

ALTER TABLE task_runs ADD COLUMN salvaged jsonb;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

ALTER TABLE task_runs DROP COLUMN IF EXISTS salvaged;

-- +goose StatementEnd
