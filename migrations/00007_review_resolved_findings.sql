-- Findings resolved by a review cycle (SPEC §26.2 FIND-014, REWORK-005).
--
-- A review MAY record which findings of the latest previous
-- changes_requested review of the same task it closes. The ids are a
-- plain JSON array of uuid strings, like the neighbouring JSON list
-- columns (tasks.acceptance_criteria, run_git_results.input_results and
-- checks are jsonb arrays; text[] in this schema holds short string
-- tags such as scopes and capabilities, not identifier lists).
-- Historical reviews get the empty array from the default.

-- +goose Up
-- +goose StatementBegin

ALTER TABLE task_reviews
    ADD COLUMN resolved_finding_ids jsonb NOT NULL DEFAULT '[]'::jsonb;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- Development rollback only: dropping resolved_finding_ids loses which
-- findings the reviews recorded after this migration closed.
ALTER TABLE task_reviews DROP COLUMN IF EXISTS resolved_finding_ids;

-- +goose StatementEnd
