-- Record which storage backend owns each artifact's content.
-- storage_path stays the opaque reference: an absolute filesystem path for
-- the filesystem backend and the S3 object key for the s3 backend.
-- Existing rows are filesystem content, which is also the column default.

-- +goose Up
-- +goose StatementBegin

ALTER TABLE artifacts
    ADD COLUMN storage_backend text NOT NULL DEFAULT 'filesystem'
    CONSTRAINT artifacts_storage_backend_check
    CHECK (storage_backend IN ('filesystem', 's3'));

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

-- Development rollback only: dropping the column loses the backend of
-- migrated S3 artifacts.
ALTER TABLE artifacts DROP CONSTRAINT IF EXISTS artifacts_storage_backend_check;
ALTER TABLE artifacts DROP COLUMN IF EXISTS storage_backend;

-- +goose StatementEnd
