-- Idempotent provisioning of the TaskMesh observer database roles
-- (OBS-SPEC-001 OBS-012b, OBS-013a, DEP-OBS-005).
--
-- Run this deploy step before the TaskMesh views migration, after it, or
-- both: the script is safe to repeat and adapts to the current schema state.
-- The observer schema itself is created by the observer migration run as
-- taskmesh_observer_migrator; this script only creates the cluster roles and
-- re-issues the read-only grants on the TaskMesh views when they exist.
--
-- Passwords are not part of this script. The operator sets the password and
-- the LOGIN attribute of both roles separately.

DO $$
DECLARE
    migrator_role constant text := 'taskmesh_observer_migrator';
    observer_role constant text := 'taskmesh_observer';
    schema_name text := coalesce(current_schema(), 'public');
    view_name text;
    missing_view boolean := false;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = migrator_role) THEN
        EXECUTE format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE', migrator_role);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = observer_role) THEN
        EXECUTE format('CREATE ROLE %I LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE', observer_role);
    END IF;

    FOREACH view_name IN ARRAY ARRAY[
        'observer_project_metadata',
        'observer_task_metadata',
        'observer_run_metadata',
        'observer_run_git_metadata',
        'observer_event_metadata'
    ] LOOP
        IF to_regclass(format('%I.%I', schema_name, view_name)) IS NULL THEN
            missing_view := true;
        END IF;
    END LOOP;

    IF missing_view THEN
        RETURN;
    END IF;

    EXECUTE format('GRANT USAGE ON SCHEMA %I TO %I', schema_name, observer_role);

    FOREACH view_name IN ARRAY ARRAY[
        'observer_project_metadata',
        'observer_task_metadata',
        'observer_run_metadata',
        'observer_run_git_metadata',
        'observer_event_metadata'
    ] LOOP
        EXECUTE format('GRANT SELECT ON %I.%I TO %I', schema_name, view_name, observer_role);
    END LOOP;
END
$$;
