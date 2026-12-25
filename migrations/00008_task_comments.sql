-- Immutable task comments (SPEC §9.4 CMT-001..CMT-006).
--
-- A comment is a short conversation message bound to one task. The author is
-- the authenticated principal; the task is the authorization boundary.
-- Optional run/review links are navigation only and are nulled (the body is
-- kept) when the referenced run or review is administratively deleted. The
-- finding link is scoped by its review in review_findings, so it needs the
-- composite foreign key.

-- +goose Up
-- +goose StatementBegin

CREATE TABLE task_comments (
    id          uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id     uuid        NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    author_id   uuid        NOT NULL REFERENCES agents (id) ON DELETE RESTRICT,
    run_id      uuid        REFERENCES task_runs (id) ON DELETE SET NULL,
    review_id   uuid,
    finding_id  uuid,
    body        text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT task_comments_body_check
        CHECK (length(body) > 0),
    CONSTRAINT task_comments_finding_review_check
        CHECK (finding_id IS NULL OR review_id IS NOT NULL),

    -- finding_id is scoped by review_id in review_findings.
    CONSTRAINT task_comments_finding_fk
        FOREIGN KEY (review_id, finding_id)
        REFERENCES review_findings (review_id, finding_id)
        ON DELETE SET NULL,
    CONSTRAINT task_comments_review_fk
        FOREIGN KEY (review_id)
        REFERENCES task_reviews (id)
        ON DELETE SET NULL
);

-- The two SET NULL actions above cannot run alone: the plain review FK
-- action fires when the review row is deleted, while the composite action
-- fires only when cascade deletes the findings — in between, review_id
-- would be NULL with finding_id still set, violating
-- task_comments_finding_review_check and aborting the review delete.
-- This BEFORE DELETE trigger nulls both links atomically first; the FK
-- actions then find no referencing rows left to update.
CREATE OR REPLACE FUNCTION task_comments_null_review_links()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    UPDATE task_comments
       SET review_id = NULL, finding_id = NULL
     WHERE review_id = OLD.id;
    RETURN OLD;
END;
$$;

CREATE TRIGGER task_comments_null_review_links_trigger
    BEFORE DELETE ON task_reviews
    FOR EACH ROW EXECUTE FUNCTION task_comments_null_review_links();

CREATE INDEX task_comments_task_created_idx
    ON task_comments (task_id, created_at DESC, id DESC);

CREATE INDEX task_comments_author_created_idx
    ON task_comments (author_id, created_at DESC);

CREATE INDEX task_comments_run_created_idx
    ON task_comments (run_id, created_at DESC)
    WHERE run_id IS NOT NULL;

CREATE INDEX task_comments_review_created_idx
    ON task_comments (review_id, created_at DESC)
    WHERE review_id IS NOT NULL;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin
DROP TABLE IF EXISTS task_comments;
DROP FUNCTION IF EXISTS task_comments_null_review_links();
-- +goose StatementEnd
