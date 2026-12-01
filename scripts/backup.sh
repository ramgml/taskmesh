#!/usr/bin/env bash
# Backup the database and the artifact volume of TaskMesh.
#
# The backup is a compressed dump of the database plus a tar archive of the
# artifact directory. The two parts belong together: a restore needs both.
set -euo pipefail

: "${TASKMESH_DATABASE_URL:?TASKMESH_DATABASE_URL is required}"
: "${TASKMESH_ARTIFACTS_ROOT:?TASKMESH_ARTIFACTS_ROOT is required}"

BACKUP_DIR="${TASKMESH_BACKUP_DIR:-./backups}"
STAMP="$(date -u +%Y%m%dT%H%M%SZ)"
TARGET="${BACKUP_DIR}/${STAMP}"

mkdir -p "${TARGET}"

echo "dumping the database"
pg_dump --format=custom --file="${TARGET}/database.dump" "${TASKMESH_DATABASE_URL}"

echo "archiving the artifacts"
tar --create --gzip --file="${TARGET}/artifacts.tar.gz" -C "${TASKMESH_ARTIFACTS_ROOT}" .

cat > "${TARGET}/manifest.json" <<MANIFEST
{
  "created_at": "$(date -u +%Y-%m-%dT%H:%M:%SZ)",
  "database": "database.dump",
  "artifacts": "artifacts.tar.gz"
}
MANIFEST

echo "the backup is ready: ${TARGET}"
