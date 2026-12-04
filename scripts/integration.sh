#!/usr/bin/env bash
# Run PostgreSQL integration tests.
#
# Requires TEST_DATABASE_URL pointing at a reachable PostgreSQL instance.
# Integration tests are never skipped silently: if the database is
# unavailable the run fails.
set -euo pipefail

cd "$(dirname "$0")/.."

if [[ -z "${TEST_DATABASE_URL:-}" ]]; then
  echo "TEST_DATABASE_URL is required for integration tests" >&2
  exit 1
fi

go test -tags=integration -count=1 ./... "$@"
