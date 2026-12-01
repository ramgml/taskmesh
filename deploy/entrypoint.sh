#!/usr/bin/env bash
# Start the TaskMesh API.
#
# The schema migrations are applied before the server starts, so a fresh
# deployment needs no manual SQL and no separate migration step.
set -euo pipefail

if [[ -n "${TASKMESH_DATABASE_DSN:-}" ]]; then
  echo "taskmesh: applying the schema migrations"
  /usr/local/bin/taskmesh-admin migrate --dsn "${TASKMESH_DATABASE_DSN}"
fi

exec /usr/local/bin/taskmesh-server
