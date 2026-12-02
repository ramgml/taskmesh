#!/usr/bin/env bash
# Watch the tasks of a deployment.
#
# The script prints the state of the tasks and the runs with an expired
# lease. A run with an expired lease is a task that looks stuck: the worker
# stopped confirming its life, so the server will hand the task over to the
# next worker that claims it.
#
#   TASKMESH_DATABASE_DSN=... ./scripts/watch.sh
#   TASKMESH_DATABASE_DSN=... ./scripts/watch.sh --interval 10
set -euo pipefail

INTERVAL=5
LIMIT=50
DSN="${TASKMESH_DATABASE_DSN:-${TASKMESH_DATABASE_URL:-}}"
ADMIN="${TASKMESH_ADMIN:-taskmesh-admin}"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --interval) INTERVAL="$2"; shift 2 ;;
    --limit) LIMIT="$2"; shift 2 ;;
    --dsn) DSN="$2"; shift 2 ;;
    --admin) ADMIN="$2"; shift 2 ;;
    -h|--help)
      sed -n '2,12p' "$0"
      exit 0
      ;;
    *) echo "unknown option: $1" >&2; exit 1 ;;
  esac
done

if [[ -z "${DSN}" ]]; then
  echo "TASKMESH_DATABASE_DSN is required" >&2
  exit 1
fi

trap 'echo; echo "the watch is stopped"' INT TERM

while true; do
  clear 2>/dev/null || true
  echo "taskmesh watch — $(date -u '+%Y-%m-%d %H:%M:%S UTC')"
  echo
  echo "== tasks =="
  "${ADMIN}" tasks --dsn "${DSN}" --limit "${LIMIT}" 2>&1 || true
  echo
  echo "== runs with an expired lease =="
  "${ADMIN}" stale --dsn "${DSN}" --limit "${LIMIT}" 2>&1 || true
  sleep "${INTERVAL}"
done
