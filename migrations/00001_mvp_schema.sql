-- TaskMesh MVP schema (SPEC §22).
--
-- The whole baseline schema is created by a single coordinated migration.
-- PostgreSQL is the only source of truth for ownership, fencing and locks.

-- +goose Up
-- +goose StatementBegin

-- gen_random_uuid() is a core PostgreSQL function since version 13, so the
-- schema does not depend on any extension.

-- ---------------------------------------------------------------- projects --

CREATE TABLE projects (
    id          uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    name        text        NOT NULL UNIQUE,
    created_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE project_git_profiles (
    id               uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id       uuid        NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    name             text        NOT NULL,
    source_remote    text        NOT NULL,
    result_remote    text        NOT NULL,
    target_branch    text        NOT NULL,
    result_ref_prefix text       NOT NULL DEFAULT 'refs/heads/taskmesh/',
    allowed_hosts    text[]      NOT NULL DEFAULT '{}',
    created_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (project_id, name)
);

CREATE INDEX project_git_profiles_project_idx
    ON project_git_profiles (project_id);

-- ------------------------------------------------------------------ agents --

CREATE TABLE agents (
    id            uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    project_id    uuid        NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    name          text        NOT NULL,
    scopes        text[]      NOT NULL DEFAULT '{}',
    capabilities  text[]      NOT NULL DEFAULT '{}',
    token_hash    text        NOT NULL UNIQUE,
    revoked_at    timestamptz,
    created_at    timestamptz NOT NULL DEFAULT now(),
    UNIQUE (project_id, name)
);

CREATE INDEX agents_project_idx ON agents (project_id);

-- ------------------------------------------------------------------- tasks --

CREATE TABLE tasks (
    id                    uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    revision              bigint      NOT NULL DEFAULT 1,
    project_id            uuid        NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    parent_task_id        uuid        REFERENCES tasks (id) ON DELETE SET NULL,
    title                 text        NOT NULL,
    instructions          text        NOT NULL DEFAULT '',
    acceptance_criteria   jsonb       NOT NULL DEFAULT '[]'::jsonb,
    status                text        NOT NULL,
    priority              integer     NOT NULL DEFAULT 0,
    required_capabilities text[]      NOT NULL DEFAULT '{}',
    execution_policy      text        NOT NULL DEFAULT 'any',
    review_policy         text        NOT NULL DEFAULT 'none',
    workspace_mode        text        NOT NULL DEFAULT 'none',
    exclusive_resources   text[]      NOT NULL DEFAULT '{}',
    max_attempts          integer     NOT NULL DEFAULT 3,
    failed_attempts       integer     NOT NULL DEFAULT 0,
    lease_seconds         integer     NOT NULL DEFAULT 300,
    available_at          timestamptz NOT NULL DEFAULT now(),
    current_run_id        uuid,
    fencing_seq           bigint      NOT NULL DEFAULT 0,
    context               jsonb       NOT NULL DEFAULT '{}'::jsonb,
    git_profile_id        uuid        REFERENCES project_git_profiles (id) ON DELETE SET NULL,
    base_commit           text,
    integration_manifest  jsonb,
    assignment_policy     text        NOT NULL DEFAULT 'any',
    preferred_agent_id    uuid        REFERENCES agents (id) ON DELETE SET NULL,
    preferred_until       timestamptz,
    created_by            uuid        REFERENCES agents (id) ON DELETE SET NULL,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT tasks_status_check CHECK (status IN
        ('pending', 'ready', 'running', 'blocked', 'review', 'done', 'failed', 'cancelled')),
    CONSTRAINT tasks_execution_policy_check CHECK (execution_policy IN ('any', 'managed')),
    CONSTRAINT tasks_review_policy_check CHECK (review_policy IN ('none', 'required')),
    CONSTRAINT tasks_workspace_mode_check CHECK (workspace_mode IN ('none', 'read', 'write')),
    CONSTRAINT tasks_assignment_policy_check CHECK
        (assignment_policy IN ('any', 'prefer_original', 'original_only')),
    CONSTRAINT tasks_max_attempts_check CHECK (max_attempts >= 1),
    CONSTRAINT tasks_failed_attempts_check CHECK (failed_attempts >= 0),
    CONSTRAINT tasks_revision_check CHECK (revision >= 1),
    CONSTRAINT tasks_fencing_seq_check CHECK (fencing_seq >= 0),
    CONSTRAINT tasks_lease_seconds_check CHECK (lease_seconds > 0)
);

-- Queue index used by claim_next: priority DESC, created_at ASC.
CREATE INDEX tasks_queue_idx
    ON tasks (status, available_at, priority DESC, created_at ASC);

CREATE INDEX tasks_project_status_idx
    ON tasks (project_id, status);

CREATE INDEX tasks_parent_idx
    ON tasks (parent_task_id);

-- Assignment preference lookup.
CREATE INDEX tasks_assignment_idx
    ON tasks (preferred_agent_id, preferred_until, status);

CREATE INDEX tasks_git_profile_idx
    ON tasks (git_profile_id);

-- ------------------------------------------------------------ dependencies --

CREATE TABLE task_dependencies (
    task_id       uuid        NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    depends_on_id uuid        NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, depends_on_id),
    CONSTRAINT task_dependencies_no_self CHECK (task_id <> depends_on_id)
);

CREATE INDEX task_dependencies_depends_on_idx
    ON task_dependencies (depends_on_id);

-- ------------------------------------------------------------------- runs --

CREATE TABLE task_runs (
    id                 uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id            uuid        NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    task_revision      bigint      NOT NULL,
    task_snapshot      jsonb       NOT NULL,
    agent_id           uuid        NOT NULL REFERENCES agents (id) ON DELETE RESTRICT,
    client_instance_id text,
    attempt            integer     NOT NULL,
    fencing_token      bigint      NOT NULL,
    status             text        NOT NULL,
    lease_expires_at   timestamptz NOT NULL,
    workspace_host_id  text,
    workspace_id       text,
    continuation_of    uuid        REFERENCES task_runs (id) ON DELETE SET NULL,
    review_id          uuid,
    -- The Git handoff is allocated at claim time and never changes
    -- afterwards. The result manifest of the run is stored separately in
    -- run_git_results.
    git_profile_id     uuid        REFERENCES project_git_profiles (id) ON DELETE RESTRICT,
    source_remote      text,
    result_remote      text,
    target_branch      text,
    result_ref         text,
    base_commit        text,
    delivery           text,
    verification_level text        NOT NULL DEFAULT 'self_reported',
    result             jsonb,
    error              jsonb,
    started_at         timestamptz NOT NULL DEFAULT now(),
    finished_at        timestamptz,

    CONSTRAINT task_runs_status_check CHECK (status IN
        ('active', 'succeeded', 'failed', 'blocked', 'released', 'expired', 'cancelled')),
    CONSTRAINT task_runs_verification_check CHECK
        (verification_level IN ('self_reported', 'runner_attested')),
    CONSTRAINT task_runs_attempt_check CHECK (attempt >= 1),
    CONSTRAINT task_runs_fencing_check CHECK (fencing_token >= 1),
    CONSTRAINT task_runs_workspace_pair_check CHECK (
        (workspace_host_id IS NULL AND workspace_id IS NULL) OR
        (workspace_host_id IS NOT NULL AND workspace_id IS NOT NULL))
);

-- At most one active run per task (SPEC §10, CLAIM-002).
CREATE UNIQUE INDEX task_runs_single_active_idx
    ON task_runs (task_id) WHERE status = 'active';

CREATE INDEX task_runs_task_idx ON task_runs (task_id);
CREATE INDEX task_runs_lease_idx ON task_runs (lease_expires_at) WHERE status = 'active';
CREATE INDEX task_runs_agent_idx ON task_runs (agent_id);
CREATE INDEX task_runs_continuation_idx ON task_runs (continuation_of);
CREATE INDEX task_runs_fencing_idx ON task_runs (task_id, fencing_token);

-- The current run of a task must reference a run of the same task.
ALTER TABLE tasks
    ADD CONSTRAINT tasks_current_run_fk
    FOREIGN KEY (current_run_id) REFERENCES task_runs (id) ON DELETE SET NULL;

-- ------------------------------------------------------- git handoff/result --

CREATE TABLE run_git_results (
    id                uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id            uuid        NOT NULL UNIQUE REFERENCES task_runs (id) ON DELETE CASCADE,
    git_profile_id    uuid        NOT NULL REFERENCES project_git_profiles (id) ON DELETE RESTRICT,
    delivery          text        NOT NULL,
    base_commit       text        NOT NULL,
    head_commit       text        NOT NULL,
    result_ref        text        NOT NULL,
    target_branch     text        NOT NULL,
    bundle_artifact_id uuid,
    input_results     jsonb       NOT NULL DEFAULT '[]'::jsonb,
    integration       jsonb,
    checks            jsonb       NOT NULL DEFAULT '[]'::jsonb,
    verification      text        NOT NULL DEFAULT 'self_reported',
    created_at        timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT run_git_results_delivery_check CHECK (delivery IN ('remote', 'bundle')),
    CONSTRAINT run_git_results_verification_check CHECK
        (verification IN ('self_reported', 'runner_attested'))
);

-- A result ref is unique per Git profile.
CREATE UNIQUE INDEX run_git_results_profile_ref_idx
    ON run_git_results (git_profile_id, result_ref);

CREATE INDEX run_git_results_head_idx ON run_git_results (head_commit);

-- ----------------------------------------------------------------- reviews --

CREATE TABLE task_reviews (
    id            uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id       uuid        NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    run_id        uuid        NOT NULL REFERENCES task_runs (id) ON DELETE RESTRICT,
    task_revision bigint      NOT NULL,
    head_commit   text,
    reviewer_id   uuid        NOT NULL REFERENCES agents (id) ON DELETE RESTRICT,
    decision      text        NOT NULL,
    summary       text        NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT task_reviews_decision_check CHECK
        (decision IN ('approved', 'changes_requested'))
);

CREATE INDEX task_reviews_task_idx ON task_reviews (task_id, created_at DESC);

-- The review that caused a rework run is linked from the run.
ALTER TABLE task_runs
    ADD CONSTRAINT task_runs_review_fk
    FOREIGN KEY (review_id) REFERENCES task_reviews (id) ON DELETE SET NULL;

CREATE TABLE review_findings (
    id         uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    review_id  uuid        NOT NULL REFERENCES task_reviews (id) ON DELETE CASCADE,
    finding_id uuid        NOT NULL,
    severity   text        NOT NULL,
    path       text,
    line       integer,
    body       text        NOT NULL,
    required   boolean     NOT NULL DEFAULT false,
    created_at timestamptz NOT NULL DEFAULT now(),

    UNIQUE (review_id, finding_id)
);

-- ------------------------------------------------------------------- locks --

-- Workspace locks are advisory but enforced transactionally. A write lock is
-- exclusive against every other read or write lock of the same key; read
-- locks are compatible with each other (SPEC §15 WS-003).
CREATE TABLE workspace_locks (
    id           uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    host_id      text        NOT NULL,
    workspace_id text        NOT NULL,
    run_id       uuid        NOT NULL REFERENCES task_runs (id) ON DELETE CASCADE,
    mode         text        NOT NULL,
    acquired_at  timestamptz NOT NULL DEFAULT now(),
    released_at  timestamptz,

    CONSTRAINT workspace_locks_mode_check CHECK (mode IN ('read', 'write'))
);

-- A write lock is unique per workspace key among active locks.
CREATE UNIQUE INDEX workspace_locks_active_write_idx
    ON workspace_locks (host_id, workspace_id)
    WHERE mode = 'write' AND released_at IS NULL;

CREATE INDEX workspace_locks_key_idx ON workspace_locks (host_id, workspace_id);
CREATE INDEX workspace_locks_run_idx ON workspace_locks (run_id);

-- Exclusive resources belong to at most one active run.
CREATE TABLE resource_locks (
    id           uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    resource     text        NOT NULL,
    run_id       uuid        NOT NULL REFERENCES task_runs (id) ON DELETE CASCADE,
    task_id      uuid        NOT NULL REFERENCES tasks (id) ON DELETE CASCADE,
    acquired_at  timestamptz NOT NULL DEFAULT now(),
    released_at  timestamptz
);

CREATE UNIQUE INDEX resource_locks_active_idx
    ON resource_locks (resource) WHERE released_at IS NULL;

CREATE INDEX resource_locks_run_idx ON resource_locks (run_id);
CREATE INDEX resource_locks_task_idx ON resource_locks (task_id);

-- ------------------------------------------------------------------ events --

CREATE TABLE task_events (
    cursor     bigserial   PRIMARY KEY,
    task_id    uuid        REFERENCES tasks (id) ON DELETE CASCADE,
    run_id     uuid        REFERENCES task_runs (id) ON DELETE CASCADE,
    agent_id   uuid        REFERENCES agents (id) ON DELETE SET NULL,
    type       text        NOT NULL,
    data       jsonb       NOT NULL DEFAULT '{}'::jsonb,
    -- A client supplied identifier makes a progress event idempotent.
    client_event_id text,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX task_events_task_cursor_idx ON task_events (task_id, cursor);
CREATE INDEX task_events_run_cursor_idx ON task_events (run_id, cursor);
CREATE INDEX task_events_cursor_idx ON task_events (cursor);

-- A progress event with a client event id is written exactly once.
CREATE UNIQUE INDEX task_events_client_event_idx
    ON task_events (run_id, client_event_id)
    WHERE client_event_id IS NOT NULL;

-- --------------------------------------------------------------- artifacts --

CREATE TABLE artifacts (
    id         uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    run_id     uuid        NOT NULL REFERENCES task_runs (id) ON DELETE CASCADE,
    project_id uuid        NOT NULL REFERENCES projects (id) ON DELETE CASCADE,
    name       text        NOT NULL,
    media_type text        NOT NULL DEFAULT 'application/octet-stream',
    size       bigint      NOT NULL,
    sha256     text        NOT NULL,
    state      text        NOT NULL DEFAULT 'staged',
    storage_path text,
    created_at timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT artifacts_state_check CHECK (state IN ('staged', 'finalized')),
    CONSTRAINT artifacts_size_check CHECK (size >= 0),
    UNIQUE (run_id, name)
);

CREATE INDEX artifacts_run_idx ON artifacts (run_id);
CREATE INDEX artifacts_project_idx ON artifacts (project_id);

-- The bundle artifact of a Git result must be a finalized artifact.
ALTER TABLE run_git_results
    ADD CONSTRAINT run_git_results_bundle_artifact_fk
    FOREIGN KEY (bundle_artifact_id) REFERENCES artifacts (id) ON DELETE SET NULL;

-- ------------------------------------------------------------ idempotency --

CREATE TABLE idempotency_records (
    id           uuid        PRIMARY KEY DEFAULT gen_random_uuid(),
    agent_id     uuid        NOT NULL REFERENCES agents (id) ON DELETE CASCADE,
    operation    text        NOT NULL,
    request_key  text        NOT NULL,
    fingerprint  text        NOT NULL,
    -- The target identifiers are recorded for conflict detection. They are
    -- plain references without foreign keys: a reservation is written
    -- before the referenced resource exists (for example when a task is
    -- created).
    task_id      uuid,
    run_id       uuid,
    artifact_id  uuid,
    status_code  integer,
    response     jsonb,
    created_at   timestamptz NOT NULL DEFAULT now(),

    CONSTRAINT idempotency_records_status_code_check
        CHECK (status_code IS NULL OR status_code BETWEEN 100 AND 599)
);

-- A request key is unique per agent and operation (SPEC §19 IDEM-001).
CREATE UNIQUE INDEX idempotency_records_scope_idx
    ON idempotency_records (agent_id, operation, request_key);

CREATE INDEX idempotency_records_created_idx ON idempotency_records (created_at);

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP TABLE IF EXISTS idempotency_records;
DROP TABLE IF EXISTS artifacts;
DROP TABLE IF EXISTS task_events;
DROP TABLE IF EXISTS resource_locks;
DROP TABLE IF EXISTS workspace_locks;
DROP TABLE IF EXISTS review_findings;
DROP TABLE IF EXISTS task_reviews;
DROP TABLE IF EXISTS run_git_results;
ALTER TABLE IF EXISTS tasks DROP CONSTRAINT IF EXISTS tasks_current_run_fk;
DROP TABLE IF EXISTS task_runs;
DROP TABLE IF EXISTS task_dependencies;
DROP TABLE IF EXISTS tasks;
DROP TABLE IF EXISTS agents;
DROP TABLE IF EXISTS project_git_profiles;
DROP TABLE IF EXISTS projects;

-- +goose StatementEnd
