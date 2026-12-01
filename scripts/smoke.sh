#!/usr/bin/env bash
# Smoke check of the task lifecycle of a running TaskMesh.
#
# The script performs the full cycle over REST: it creates a task, claims it,
# sends a heartbeat and a progress event, completes the run and verifies the
# final state of the task. It needs a bearer token of an agent identity and a
# running API.
#
#   TASKMESH_SMOKE_TOKEN=tm_... ./scripts/smoke.sh http://127.0.0.1:8090
set -euo pipefail

BASE="${1:-${TASKMESH_SMOKE_URL:-http://127.0.0.1:8090}}"
TOKEN="${TASKMESH_SMOKE_TOKEN:-}"
PREFIX="${TASKMESH_SMOKE_PREFIX:-smoke-$$}"

if [[ -z "$TOKEN" ]]; then
  echo "TASKMESH_SMOKE_TOKEN is required" >&2
  exit 1
fi

api() {
  local method="$1" path="$2" body="${3:-}"
  if [[ -n "$body" ]]; then
    curl -sS -X "$method" "$BASE$path" \
      -H "Authorization: Bearer $TOKEN" \
      -H "Content-Type: application/json" \
      -d "$body"
  else
    curl -sS -X "$method" "$BASE$path" -H "Authorization: Bearer $TOKEN"
  fi
}

fail() {
  echo "smoke: $1" >&2
  exit 1
}

echo "smoke: the api is $BASE"

# 1. Постановка задачи.
task="$(api POST /v1/tasks "$(jq -nc --arg p "$PREFIX" \
  '{title: ("smoke " + $p), instructions: "проверка жизненного цикла",
    acceptance_criteria: ["жизненный цикл пройден"], request_key: ($p + "-create")}')")" \
  || fail "the task creation failed"

task_id="$(jq -r '.id' <<<"$task")"
[[ -n "$task_id" && "$task_id" != "null" ]] || fail "the task id is missing: $task"
echo "smoke: the task $task_id is created with the status $(jq -r '.status' <<<"$task")"

# 2. Получение задачи.
claim="$(api POST /v1/claims "$(jq -nc --arg p "$PREFIX" \
  '{request_key: ($p + "-claim")}')")" || fail "the claim failed"

claimed="$(jq -r '.claimed' <<<"$claim")"
[[ "$claimed" == "true" ]] || fail "no task was claimed: $claim"
run_id="$(jq -r '.run.id' <<<"$claim")"
fence="$(jq -r '.run.fencing_token' <<<"$claim")"
echo "smoke: the run $run_id is claimed with the fencing token $fence"

# 3. Heartbeat.
heartbeat="$(api POST "/v1/runs/$run_id/heartbeat" \
  "$(jq -nc --argjson f "$fence" '{fencing_token: $f, lease_seconds: 600}')")" \
  || fail "the heartbeat failed"
echo "smoke: the lease is extended to $(jq -r '.lease_expires_at' <<<"$heartbeat")"

# 4. Progress.
progress="$(api POST "/v1/runs/$run_id/events" \
  "$(jq -nc --argjson f "$fence" --arg p "$PREFIX" \
    '{fencing_token: $f, client_event_id: ($p + "-progress"), message: "жизненный цикл идёт"}')")" \
  || fail "the progress event failed"
echo "smoke: the progress event is stored with the cursor $(jq -r '.event.cursor' <<<"$progress")"

# 5. Завершение.
complete="$(api POST "/v1/runs/$run_id/complete" \
  "$(jq -nc --argjson f "$fence" \
    '{fencing_token: $f, result: {outcome: "success", summary: "smoke"}}')")" \
  || fail "the completion failed"
[[ "$(jq -r '.task.status' <<<"$complete")" == "done" ]] \
  || fail "the task is not done: $complete"
echo "smoke: the run is succeeded and the task is done"

# 6. Итоговое состояние.
detail="$(api GET "/v1/tasks/$task_id")" || fail "the task read failed"
[[ "$(jq -r '.task.current_run_id // "none"' <<<"$detail")" == "none" ]] \
  || fail "the task still owns a run"
echo "smoke: the task is released and the lifecycle is complete"
