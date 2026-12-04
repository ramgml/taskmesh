-- Minimal fixture migration used by the testkit self-test.
--
-- It intentionally does not depend on the production schema so that the
-- harness can be verified before IMP-101 lands.

-- +goose Up
CREATE TABLE testkit_fixtures (
    id bigserial PRIMARY KEY,
    name text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- +goose Down
DROP TABLE testkit_fixtures;
