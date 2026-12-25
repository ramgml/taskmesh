-- Split content identity from the lifecycle version (CONTENT_REVISION_PROPOSAL,
-- variant A). tasks.revision stays the lifecycle version and the optimistic
-- concurrency token; tasks.content_revision is the content identity captured
-- by a run snapshot and checked by a review.
--
-- tasks.content_revision is backfilled as tasks.revision: the baseline kept
-- no history of which updates changed content, so the lifecycle revision is
-- the only deterministic mapping. task_runs.task_revision keeps its stored
-- value (legacy content revision under the same mapping) and the immutable
-- task_snapshot JSON only gains the additive content_revision field.
-- task_reviews is immutable audit and is not rewritten.

-- +goose Up
-- +goose StatementBegin

ALTER TABLE tasks ADD COLUMN content_revision bigint;

UPDATE tasks SET content_revision = revision;

ALTER TABLE tasks ALTER COLUMN content_revision SET DEFAULT 1;
ALTER TABLE tasks ALTER COLUMN content_revision SET NOT NULL;
ALTER TABLE tasks ADD CONSTRAINT tasks_content_revision_check
    CHECK (content_revision >= 1);

ALTER TABLE task_runs ADD COLUMN task_lifecycle_revision bigint;

UPDATE task_runs
SET task_lifecycle_revision = COALESCE(
        NULLIF(task_snapshot ->> 'revision', '')::bigint,
        task_revision);

UPDATE task_runs
SET task_snapshot = task_snapshot
    || jsonb_build_object('content_revision', task_revision)
WHERE NOT (task_snapshot ? 'content_revision');

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- Development rollback only: dropping content_revision loses the content /
-- lifecycle distinction recorded after this migration.
ALTER TABLE tasks DROP CONSTRAINT IF EXISTS tasks_content_revision_check;
ALTER TABLE tasks ALTER COLUMN content_revision DROP DEFAULT;
ALTER TABLE tasks DROP COLUMN IF EXISTS content_revision;
ALTER TABLE task_runs DROP COLUMN IF EXISTS task_lifecycle_revision;

-- +goose StatementEnd
