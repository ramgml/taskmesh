#!/usr/bin/env bash
# Restore the database and the artifact volume of TaskMesh.
#
# The script refuses to overwrite an existing database without an explicit
# confirmation, so a restore never destroys data silently.
set -euo pipefail

: "${TASKMESH_DATABASE_URL:?TASKMESH_DATABASE_URL is required}"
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
pg_restore --clean --if-exists --no-owner --dbname="${TASKMESH_DATABASE_URL}" \
  "${SOURCE}/database.dump"

if [[ -f "${SOURCE}/artifacts.tar.gz" ]]; then
  echo "restoring the artifacts"
  mkdir -p "${TASKMESH_ARTIFACTS_ROOT}"
  tar --extract --gzip --file="${SOURCE}/artifacts.tar.gz" \
    -C "${TASKMESH_ARTIFACTS_ROOT}"
fi

echo "the restore is complete"
