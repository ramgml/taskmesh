-- Idempotent provisioning of the TaskMesh observer database roles
-- (OBS-SPEC-001 OBS-012b, OBS-013a, DEP-OBS-005).
--
-- Run this deploy step before the TaskMesh views migration, after it, or
-- both: the script is safe to repeat and adapts to the current schema state.
-- It must run as a role with CREATEROLE and the right to grant CREATE on the
-- database (the database owner or a superuser), otherwise creating a role or
-- the GRANT below fails.
--
-- The script creates the cluster roles only. taskmesh_observer_migrator owns
-- the observer schema and receives CREATE on the database; the schema itself
-- is created by the observer migration (OBS-IMP-003), not by this script.
-- The read-only grants on the TaskMesh views are re-issued here when the views
-- exist in the current schema.
--
-- Roles are created with NOLOGIN. The operator enables LOGIN and sets the
-- password separately with ALTER ROLE.

DO $$
DECLARE
    migrator_role constant text := 'taskmesh_observer_migrator';
    observer_role constant text := 'taskmesh_observer';
    schema_name text := coalesce(current_schema(), 'public');
    view_name text;
    missing_view boolean := false;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = migrator_role) THEN
        EXECUTE format('CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE', migrator_role);
    END IF;

    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = observer_role) THEN
        EXECUTE format('CREATE ROLE %I NOLOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE', observer_role);
    END IF;

    -- The observer migration creates the observer schema as the migrator, so
    -- the migrator needs CREATE on the current database. The schema itself is
    -- not created here.
    EXECUTE format('GRANT CREATE ON DATABASE %I TO %I', current_database(), migrator_role);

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
        RAISE WARNING 'observer views not found in schema %; grants skipped', schema_name;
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
