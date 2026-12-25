-- Expose the split task revisions to the observer read-only contract
-- (CONTENT_REVISION_PROPOSAL, variant A). tasks.revision in the view stays
-- the lifecycle version; the additive content_revision is the content
-- identity. task_runs.task_revision already stores the content token after
-- migration 00005, so run_content_revision is its explicit alias. Existing
-- columns keep their position and type so CREATE OR REPLACE VIEW is safe
-- and grants on the views are preserved.

-- +goose Up
-- +goose StatementBegin

CREATE OR REPLACE VIEW observer_task_metadata WITH (security_invoker = false) AS
SELECT t.id,
       t.project_id,
       t.title,
       t.status,
       t.revision,
       t.updated_at,
       t.current_run_id,
       t.base_commit,
       t.review_policy,
       t.content_revision
FROM tasks AS t;

CREATE OR REPLACE VIEW observer_run_metadata WITH (security_invoker = false) AS
SELECT r.id,
       r.task_id,
       r.task_revision AS run_task_revision,
       r.attempt,
       r.status,
       r.started_at,
       r.finished_at,
       r.task_revision AS run_content_revision
FROM task_runs AS r;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

CREATE OR REPLACE VIEW observer_task_metadata WITH (security_invoker = false) AS
SELECT t.id,
       t.project_id,
       t.title,
       t.status,
       t.revision,
       t.updated_at,
       t.current_run_id,
       t.base_commit,
       t.review_policy
FROM tasks AS t;

CREATE OR REPLACE VIEW observer_run_metadata WITH (security_invoker = false) AS
SELECT r.id,
       r.task_id,
       r.task_revision AS run_task_revision,
       r.attempt,
       r.status,
       r.started_at,
       r.finished_at
FROM task_runs AS r;

-- +goose StatementEnd
