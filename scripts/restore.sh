#!/usr/bin/env bash
# Restore the database and the artifact volume of TaskMesh.
#
# The script refuses to overwrite an existing database without an explicit
# confirmation, so a restore never destroys data silently.
set -euo pipefail

# The DSN is the main variable, the URL stays as a fallback.
: "${TASKMESH_DATABASE_DSN:=${TASKMESH_DATABASE_URL:-}}"
: "${TASKMESH_DATABASE_DSN:?TASKMESH_DATABASE_DSN is required}"
: "${TASKMESH_ARTIFACTS_ROOT:?TASKMESH_ARTIFACTS_ROOT is required}"

if [[ $# -lt 1 ]]; then
  echo "usage: $0 <backup-directory>" >&2
  exit 1
fi

SOURCE="$1"
if [[ ! -f "${SOURCE}/database.dump" ]]; then
  echo "the backup does not contain a database dump" >&2
  exit 1
fi

if [[ "${TASKMESH_RESTORE_CONFIRM:-}" != "yes" ]]; then
  echo "the restore replaces the current database and artifacts" >&2
  echo "set TASKMESH_RESTORE_CONFIRM=yes to continue" >&2
  exit 1
fi

echo "restoring the database"
if [[ -n "${TASKMESH_POSTGRES_CONTAINER:-}" ]]; then
  docker exec -i "${TASKMESH_POSTGRES_CONTAINER}" \
    pg_restore --clean --if-exists --no-owner \
    --username="${TASKMESH_POSTGRES_USER:-taskmesh}" \
    --dbname="${TASKMESH_POSTGRES_DB:-taskmesh}" < "${SOURCE}/database.dump"
else
  pg_restore --clean --if-exists --no-owner --dbname="${TASKMESH_DATABASE_DSN}" \
    "${SOURCE}/database.dump"
fi

if [[ -f "${SOURCE}/artifacts.tar.gz" ]]; then
  echo "restoring the artifacts"
  mkdir -p "${TASKMESH_ARTIFACTS_ROOT}"
  tar --extract --gzip --file="${SOURCE}/artifacts.tar.gz" \
    -C "${TASKMESH_ARTIFACTS_ROOT}"
fi

echo "the restore is complete"
