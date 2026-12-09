-- Observer read-only contract (OBS-SPEC-001 OBS-012, OBS-012a, OBS-014).
--
-- The five views below are the only TaskMesh metadata the observer runtime
-- role may read. They are deliberately security definer
-- (security_invoker = false): the owner reads the tables, the observer role
-- reads only the views. Free text of a task, a run result, checks and
-- artifacts stay outside of this contract.
--
-- The GRANT below is conditional: the migration must stay safe when the
-- observer roles do not exist yet (OBS-014). Roles are provisioned by a
-- deploy step, not by goose (OBS-013a).

-- +goose Up
-- +goose StatementBegin

CREATE VIEW observer_project_metadata WITH (security_invoker = false) AS
SELECT p.id,
       p.name
FROM projects AS p;

CREATE VIEW observer_task_metadata WITH (security_invoker = false) AS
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

CREATE VIEW observer_run_metadata WITH (security_invoker = false) AS
SELECT r.id,
       r.task_id,
       r.task_revision AS run_task_revision,
       r.attempt,
       r.status,
       r.started_at,
       r.finished_at
FROM task_runs AS r;

CREATE VIEW observer_run_git_metadata WITH (security_invoker = false) AS
SELECT g.run_id,
       g.base_commit,
       g.head_commit,
       g.result_ref,
       g.git_profile_id
FROM run_git_results AS g;

CREATE VIEW observer_event_metadata WITH (security_invoker = false) AS
SELECT e.cursor AS source_cursor,
       e.task_id,
       e.run_id,
       e.type,
       CASE
           WHEN e.type = 'task.failed' AND e.data->>'status' IS NULL THEN 'failed'
           ELSE e.data->>'status'
       END AS resulting_status,
       e.created_at
FROM task_events AS e;

DO $$
DECLARE
    observer_role constant text := 'taskmesh_observer';
    view_name text;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = observer_role) THEN
        RETURN;
    END IF;

    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I',
        coalesce(current_schema(), 'public'), observer_role);

    FOREACH view_name IN ARRAY ARRAY[
        'observer_project_metadata',
        'observer_task_metadata',
        'observer_run_metadata',
        'observer_run_git_metadata',
        'observer_event_metadata'
    ] LOOP
        EXECUTE format('GRANT SELECT ON %I.%I TO %I',
            coalesce(current_schema(), 'public'), view_name, observer_role);
    END LOOP;
END
$$;

-- +goose StatementEnd

-- +goose Down
-- +goose StatementBegin

DROP VIEW IF EXISTS observer_event_metadata;
DROP VIEW IF EXISTS observer_run_git_metadata;
DROP VIEW IF EXISTS observer_run_metadata;
DROP VIEW IF EXISTS observer_task_metadata;
DROP VIEW IF EXISTS observer_project_metadata;

-- +goose StatementEnd
