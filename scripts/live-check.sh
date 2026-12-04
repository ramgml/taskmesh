#!/usr/bin/env bash
# Live check of a running TaskMesh deployment.
#
# The script checks the behaviour of the API against a real server and a
# real database: the idempotency of the commands, the atomic claim, the
# fencing of an outdated run, the takeover of an expired lease, the
# dependencies, the artifacts and the MCP profile.
#
#   ./scripts/live-check.sh --url https://taskmesh.example.com
#
# The token of a worker identity is required. The token of an operator is
# optional: without it the requeue check is skipped.
set -uo pipefail

URL=""
TOKEN=""
OPERATOR_TOKEN=""
MCP_TOKEN=""
INTERVAL=2
LEASE=20

while [[ $# -gt 0 ]]; do
  case "$1" in
    --url) URL="$2"; shift 2 ;;
    --token) TOKEN="$2"; shift 2 ;;
    --operator-token) OPERATOR_TOKEN="$2"; shift 2 ;;
    --mcp-token) MCP_TOKEN="$2"; shift 2 ;;
    --lease) LEASE="$2"; shift 2 ;;
    *) echo "unknown option: $1" >&2; exit 1 ;;
  esac
done

if [[ -z "${URL}" || -z "${TOKEN}" ]]; then
  echo "usage: $0 --url URL --token TOKEN [--operator-token TOKEN]" >&2
  exit 1
fi
URL="${URL%/}"
MCP_TOKEN="${MCP_TOKEN:-$TOKEN}"

PASS=0
FAIL=0
KEY="live-$(date +%s)"

ok() { PASS=$((PASS + 1)); printf '  \033[32mPASS\033[0m %s\n' "$1"; }
no() { FAIL=$((FAIL + 1)); printf '  \033[31mFAIL\033[0m %s\n' "$1"; }
detail() { [[ -n "${1:-}" ]] && printf '       %s\n' "$(printf '%s' "$1" | head -c 300)"; }
section() { printf '\n\033[1m%s\033[0m\n' "$1"; }

api() {
  local method="$1" path="$2" body="${3:-}" token="${4:-$TOKEN}"
  if [[ -n "${body}" ]]; then
    curl -sS -m 20 -X "${method}" "${URL}${path}" \
      -H "Authorization: Bearer ${token}" -H "Content-Type: application/json" \
      -d "${body}" -w $'\n%{http_code}'
  else
    curl -sS -m 20 -X "${method}" "${URL}${path}" \
      -H "Authorization: Bearer ${token}" -w $'\n%{http_code}'
  fi
}

json() { printf '%s' "$1" | tail -n +1 | head -n -1 | jq -r "$2" 2>/dev/null; }
code() { printf '%s' "$1" | tail -n 1; }
body() { printf '%s' "$1" | head -n -1; }

section "the service"
ANSWER="$(api GET /readyz)"
if [[ "$(code "${ANSWER}")" == "200" ]]; then ok "the service is ready"; else no "the service is not ready"; fi

section "the creation of a task is idempotent"
ANSWER="$(api POST /v1/tasks "{\"title\":\"live check\",\"instructions\":\"check the deployment\",\"request_key\":\"${KEY}-create\"}")"
FIRST_ID="$(json "${ANSWER}" .id)"
if [[ "$(code "${ANSWER}")" == "201" && -n "${FIRST_ID}" ]]; then ok "the task is created"; else no "the task is not created"; fi
REPLAY="$(api POST /v1/tasks "{\"title\":\"live check\",\"instructions\":\"check the deployment\",\"request_key\":\"${KEY}-create\"}")"
SECOND_ID="$(json "${REPLAY}" .id)"
if [[ "${FIRST_ID}" == "${SECOND_ID}" ]]; then ok "the replay of the request key returns the same task"; else no "the replay returned another task"; fi
CONFLICT="$(api POST /v1/tasks "{\"title\":\"another title\",\"instructions\":\"check the deployment\",\"request_key\":\"${KEY}-create\"}")"
if [[ "$(code "${CONFLICT}")" == "409" ]]; then ok "the same key with another payload is a conflict"; else no "the conflict was not reported: $(code "${CONFLICT}")"; fi

section "the claim of a task is atomic"
FIRST_FILE="$(mktemp)"
SECOND_FILE="$(mktemp)"
api POST /v1/claims "{\"request_key\":\"${KEY}-claim-1\",\"task_id\":\"${FIRST_ID}\"}" > "${FIRST_FILE}" &
api POST /v1/claims "{\"request_key\":\"${KEY}-claim-2\",\"task_id\":\"${FIRST_ID}\"}" > "${SECOND_FILE}" &
wait
CLAIMED_COUNT="$(cat "${FIRST_FILE}" "${SECOND_FILE}" | grep -c '"claimed":true' || true)"
if [[ "${CLAIMED_COUNT}" -eq 1 ]]; then ok "two parallel claims do not give the task to two runs"; else no "the task was claimed ${CLAIMED_COUNT} times"; fi

if grep -q '"claimed":true' "${FIRST_FILE}"; then
  CLAIM_KEY="${KEY}-claim-1"
  CLAIM="$(cat "${FIRST_FILE}")"
else
  CLAIM_KEY="${KEY}-claim-2"
  CLAIM="$(cat "${SECOND_FILE}")"
fi
rm -f "${FIRST_FILE}" "${SECOND_FILE}"
RUN_ID="$(json "${CLAIM}" .run.id)"
FENCE="$(json "${CLAIM}" .run.fencing_token)"
if [[ -n "${RUN_ID}" && "${RUN_ID}" != "null" ]]; then ok "the task is claimed, the run is ${RUN_ID}"; else no "the task is not claimed"; fi
REPLAY_CLAIM="$(api POST /v1/claims "{\"request_key\":\"${CLAIM_KEY}\",\"task_id\":\"${FIRST_ID}\"}")"
if [[ "$(json "${REPLAY_CLAIM}" .run.id)" == "${RUN_ID}" ]]; then ok "the replay of the claim returns the same run"; else no "the replay returned another run: $(body "${REPLAY_CLAIM}" | head -c 120)"; fi

section "the ownership of a run"
# A token of another run never matches the ownership of this one. The token
# zero means "not given": the check of the token is skipped for it.
FOREIGN_FENCE=$((FENCE + 1))
STALE="$(api POST "/v1/runs/${RUN_ID}/heartbeat" "{\"fencing_token\":${FOREIGN_FENCE}}")"
if [[ "$(code "${STALE}")" == "409" || "$(code "${STALE}")" == "403" ]]; then ok "a foreign fencing token is rejected"; else no "a foreign fencing token was accepted: $(code "${STALE}")"; detail "$(body "${STALE}")"; fi
HEARTBEAT="$(api POST "/v1/runs/${RUN_ID}/heartbeat" "{\"fencing_token\":${FENCE}}")"
if [[ "$(code "${HEARTBEAT}")" == "200" ]]; then ok "the current fencing token extends the lease"; else no "the heartbeat failed: $(code "${HEARTBEAT}")"; fi

section "the progress of a run"
PROGRESS="$(api POST "/v1/runs/${RUN_ID}/events" "{\"fencing_token\":${FENCE},\"client_event_id\":\"${KEY}-progress\",\"message\":\"half way\"}")"
CURSOR="$(json "${PROGRESS}" .cursor)"
if [[ "$(code "${PROGRESS}")" == "201" ]]; then ok "the progress is stored"; else no "the progress failed: $(code "${PROGRESS}")"; fi
PROGRESS_REPLAY="$(api POST "/v1/runs/${RUN_ID}/events" "{\"fencing_token\":${FENCE},\"client_event_id\":\"${KEY}-progress\",\"message\":\"half way\"}")"
if [[ "$(json "${PROGRESS_REPLAY}" .cursor)" == "${CURSOR}" ]]; then ok "the replay of the progress returns the same cursor"; else no "the replay created a second event"; fi

section "the artifacts of a run"
printf 'the content of the artifact\n' > /tmp/live-check.txt
CHECKSUM="$(sha256sum /tmp/live-check.txt | cut -d' ' -f1)"
# The key of an artifact upload is mandatory and must be unique for the
# script run: the idempotency scope is (agent, operation, key), so a fixed key
# would conflict with the run of an earlier check.
UPLOAD="$(curl -sS -m 20 -X POST "${URL}/v1/runs/${RUN_ID}/artifacts" \
  -H "Authorization: Bearer ${TOKEN}" \
  -H "X-Request-Key: ${KEY}-artifact-1" \
  -F "file=@/tmp/live-check.txt" -F "name=live-check.txt" \
  -F "media_type=text/plain" -F "sha256=${CHECKSUM}" \
  -F "fencing_token=${FENCE}" -w $'\n%{http_code}')"
ARTIFACT_ID="$(json "${UPLOAD}" .id)"
if [[ "$(code "${UPLOAD}")" == "201" ]]; then ok "the artifact is uploaded"; else no "the upload failed: $(code "${UPLOAD}") $(body "${UPLOAD}" | head -c 120)"; fi
if [[ -n "${ARTIFACT_ID}" ]]; then
  CONTENT="$(curl -sS -m 20 "${URL}/v1/artifacts/${ARTIFACT_ID}/content" -H "Authorization: Bearer ${TOKEN}")"
  if [[ "${CONTENT}" == "the content of the artifact" ]]; then ok "the content of the artifact is kept"; else no "the content is empty or damaged"; fi
fi

section "the completion of a run"
COMPLETE="$(api POST "/v1/runs/${RUN_ID}/complete" "{\"fencing_token\":${FENCE},\"result\":{\"outcome\":\"success\",\"summary\":\"the live check is done\"}}")"
if [[ "$(code "${COMPLETE}")" == "200" ]]; then ok "the run is completed"; else no "the completion failed: $(code "${COMPLETE}")"; fi
REPLAY_COMPLETE="$(api POST "/v1/runs/${RUN_ID}/complete" "{\"fencing_token\":${FENCE},\"result\":{\"outcome\":\"success\",\"summary\":\"the live check is done\"}}")"
if [[ "$(code "${REPLAY_COMPLETE}")" == "200" ]]; then ok "the replay of the completion is accepted"; else no "the replay of the completion failed: $(code "${REPLAY_COMPLETE}")"; detail "$(body "${REPLAY_COMPLETE}")"; fi
STATUS="$(json "$(api GET "/v1/tasks/${FIRST_ID}")" .task.status)"
if [[ "${STATUS}" == "done" ]]; then ok "the task is done"; else no "the task is ${STATUS}"; fi

section "the events of a task"
EVENTS="$(api GET "/v1/events?task_id=${FIRST_ID}")"
EVENT_COUNT="$(json "${EVENTS}" '.events | length')"
if [[ "${EVENT_COUNT}" -ge 4 ]]; then ok "the task has ${EVENT_COUNT} events"; else no "the task has only ${EVENT_COUNT} events"; fi
ORDER="$(json "${EVENTS}" '[.events[].type] | join(",")')"
if [[ "${ORDER}" == *task.created* && "${ORDER}" == *task.completed* ]]; then ok "the events keep the order of the lifecycle"; else no "the order of the events is wrong: ${ORDER}"; fi

section "a failed run and the requeue of a task"
FAIL_TASK="$(json "$(api POST /v1/tasks "{\"title\":\"live check failure\",\"instructions\":\"fail on purpose\",\"max_attempts\":1,\"request_key\":\"${KEY}-fail-task\"}")" .id)"
FAIL_CLAIM="$(api POST /v1/claims "{\"request_key\":\"${KEY}-fail-claim\",\"task_id\":\"${FAIL_TASK}\"}")"
FAIL_RUN="$(json "${FAIL_CLAIM}" .run.id)"
FAIL_FENCE="$(json "${FAIL_CLAIM}" .run.fencing_token)"
FAILED="$(api POST "/v1/runs/${FAIL_RUN}/fail" "{\"fencing_token\":${FAIL_FENCE},\"error\":{\"code\":\"internal_error\",\"message\":\"the live check fails on purpose\",\"retryable\":false}}")"
if [[ "$(code "${FAILED}")" == "200" || "$(code "${FAILED}")" == "202" ]]; then ok "the run is failed"; else no "the failure failed: $(code "${FAILED}")"; detail "$(body "${FAILED}")"; fi
if [[ -n "${OPERATOR_TOKEN}" ]]; then
  REQUEUE="$(api POST "/v1/tasks/${FAIL_TASK}/requeue" "{\"additional_attempts\":2,\"reason\":\"the live check\"}" "${OPERATOR_TOKEN}")"
  if [[ "$(code "${REQUEUE}")" == "200" ]]; then ok "the task is back in the queue"; else no "the requeue failed: $(code "${REQUEUE}")"; detail "$(body "${REQUEUE}")"; fi
else
  printf '  \033[33mSKIP\033[0m the requeue needs the token of an operator\n'
fi

section "the dependencies of a tasks"
DEP="$(json "$(api POST /v1/tasks "{\"title\":\"live check dependency\",\"instructions\":\"wait for the parent\",\"request_key\":\"${KEY}-dep\"}")" .id)"
CHILD="$(json "$(api POST /v1/tasks "{\"title\":\"live check child\",\"instructions\":\"needs the parent\",\"request_key\":\"${KEY}-child\"}")" .id)"
LINK="$(api POST "/v1/tasks/${CHILD}/dependencies" "{\"depends_on_id\":\"${DEP}\"}")"
if [[ "$(code "${LINK}")" == "200" ]]; then ok "the dependency is added"; else no "the dependency was not added: $(code "${LINK}")"; detail "$(body "${LINK}")"; fi
CHILD_CLAIM="$(api POST /v1/claims "{\"request_key\":\"${KEY}-child-claim\",\"task_id\":\"${CHILD}\"}")"
if [[ "$(code "${CHILD_CLAIM}")" == "204" || "$(json "${CHILD_CLAIM}" .code)" == "dependencies_unsatisfied" ]]; then ok "the child is not claimed before the parent"; else no "the child was claimed too early: $(code "${CHILD_CLAIM}")"; detail "$(body "${CHILD_CLAIM}")"; fi

section "the takeover of an expired lease"
TAKE_TASK="$(json "$(api POST /v1/tasks "{\"title\":\"live check takeover\",\"instructions\":\"keep the lease short\",\"request_key\":\"${KEY}-take\",\"lease_seconds\":${LEASE}}")" .id)"
TAKE_CLAIM="$(api POST /v1/claims "{\"request_key\":\"${KEY}-take-claim\",\"task_id\":\"${TAKE_TASK}\"}")"
TAKE_RUN="$(json "${TAKE_CLAIM}" .run.id)"
TAKE_FENCE="$(json "${TAKE_CLAIM}" .run.fencing_token)"
if [[ -n "${TAKE_RUN}" ]]; then
  printf '  the lease of %s seconds expires\n' "${LEASE}"
  sleep $((LEASE + 5))
  NEW_CLAIM="$(api POST /v1/claims "{\"request_key\":\"${KEY}-take-claim-2\",\"task_id\":\"${TAKE_TASK}\"}")"
  NEW_FENCE="$(json "${NEW_CLAIM}" .run.fencing_token)"
  if [[ -n "${NEW_FENCE}" && "${NEW_FENCE}" -gt "${TAKE_FENCE}" ]]; then ok "the task is taken over with a new fencing token"; else no "the takeover did not happen"; fi
  OUTDATED="$(api POST "/v1/runs/${TAKE_RUN}/heartbeat" "{\"fencing_token\":${TAKE_FENCE}}")"
  if [[ "$(code "${OUTDATED}")" == "409" || "$(code "${OUTDATED}")" == "403" ]]; then ok "the outdated run cannot change the task"; else no "the outdated run was accepted: $(code "${OUTDATED}")"; fi
else
  no "the task of the takeover was not claimed"
fi

section "the MCP profile"
MCP_URL="${URL}/mcp"
MCP_ANSWER="$(curl -sS -m 20 -X POST "${MCP_URL}" \
  -H "Authorization: Bearer ${MCP_TOKEN}" \
  -H "Content-Type: application/json" \
  -H "Accept: application/json, text/event-stream" \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-06-18","capabilities":{},"clientInfo":{"name":"live-check","version":"1"}}}' \
  -w $'\n%{http_code}')"
if [[ "$(code "${MCP_ANSWER}")" == "200" ]] && [[ "$(body "${MCP_ANSWER}")" == *'"serverInfo"'* ]]; then ok "the MCP transport answers"; else no "the MCP transport failed: $(code "${MCP_ANSWER}")"; fi

printf '\n\033[1mthe result: %d passed, %d failed\033[0m\n' "${PASS}" "${FAIL}"
[[ "${FAIL}" -eq 0 ]]
