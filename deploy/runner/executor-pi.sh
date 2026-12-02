#!/usr/bin/env bash
# Executor of a managed task: the coding agent pi does the work.
#
# The agent reads the description of the task from the standard input and
# writes the answer of the task as JSON on the standard output. The whole
# log of the agent goes to report.md, so the standard output stays a valid
# JSON document.
set -euo pipefail

WORKSPACE="${TASKMESH_WORKSPACE:-$(pwd)}"
cd "${WORKSPACE}"

# The agent of the node is installed with mise: its shims are not always on
# the path of a non interactive shell.
export PATH="/root/.local/share/mise/shims:${PATH}"

PAYLOAD="$(cat)"
read_task() {
  printf '%s' "${PAYLOAD}" | jq -r "$1" 2>/dev/null || true
}

TASK_ID="$(read_task '.task_id')"
TITLE="$(read_task '.title')"
INSTRUCTIONS="$(read_task '.instructions')"
CRITERIA="$(read_task '.acceptance_criteria // [] | join("\n- ")')"

PROMPT="Ты работаешь как исполнитель задачи в системе TaskMesh.

Рабочий каталог: ${WORKSPACE}. Все файлы, которые ты создаёшь или меняешь,
должны лежать в этом каталоге.

Задача: ${TITLE}

Инструкции:
${INSTRUCTIONS}
"
if [[ -n "${CRITERIA}" ]]; then
  PROMPT="${PROMPT}
Критерии приёмки:
- ${CRITERIA}
"
fi
PROMPT="${PROMPT}
Выполни задачу и в конце ответь коротким отчётом: что сделано, какие
файлы созданы или изменены, и выполнены ли критерии приёмки."

echo "task ${TASK_ID} is handed to the agent" >&2

REPORT="${WORKSPACE}/report.md"
set +e
printf '%s\n' "${PROMPT}" | timeout "${TASKMESH_EXECUTOR_TIMEOUT:-1800}" \
  pi --print --no-session --mode text > "${REPORT}" 2>&1
STATUS=$?
set -e

if [[ ${STATUS} -ne 0 ]]; then
  echo "the agent failed with the status ${STATUS}" >&2
  tail -20 "${REPORT}" >&2 || true
  jq -n --arg summary "the agent failed with the status ${STATUS}" \
    '{outcome: "failure", summary: $summary, checks: []}'
  exit "${STATUS}"
fi

SUMMARY="$(tail -40 "${REPORT}" | tr '\n' ' ' | sed 's/  */ /g' | cut -c1-900)"
jq -n --arg summary "${SUMMARY}" --arg title "${TITLE}" \
  '{outcome: "success", summary: ($summary | . + " (" + $title + ")"), checks: []}'
