#!/usr/bin/env bash
# Executor of a managed task: the coding agent pi does the work.
#
# The agent reads the description of the task from the standard input and
# writes the answer of the task as JSON on the standard output. The answer
# of the agent goes to report.md, its diagnostics go to agent.log, so the
# standard output stays a valid JSON document.
#
# The model service of the agent does not always close the stream of the
# answer: the agent then waits for the end of the connection forever. The
# timeout of the executor is the protection against it. A task that runs out
# of time fails with a retryable error and comes back to the queue.
set -euo pipefail

WORKSPACE="${TASKMESH_WORKSPACE:-$(pwd)}"
cd "${WORKSPACE}"

# The agent of the node is installed with mise on some nodes: its shims are
# not always on the path of a non interactive shell.
if [[ -d /root/.local/share/mise/shims ]]; then
  export PATH="/root/.local/share/mise/shims:${PATH}"
fi

PAYLOAD="$(cat)"
read_task() {
  printf '%s' "${PAYLOAD}" | jq -r "$1" 2>/dev/null || true
}

TASK_ID="$(read_task '.task_id')"
TITLE="$(read_task '.title')"
INSTRUCTIONS="$(read_task '.instructions')"
CRITERIA="$(read_task '.acceptance_criteria // [] | join("\n- ")')"

# The source of the task is cloned before the agent starts: the agent has to
# work on the real tree of the project, not on an empty workspace.
SOURCE="${TASKMESH_GIT_SOURCE:-}"
if [[ -n "${SOURCE}" && ! -d .git ]]; then
  git init -q
  git remote add origin "${SOURCE}"
  git fetch -q --depth 1 origin "${TASKMESH_GIT_BRANCH:-main}"
  git checkout -q -b "task/${TASK_ID:-run}" FETCH_HEAD
  echo "the source ${SOURCE} is checked out" >&2
fi

PROMPT="Ты работаешь как исполнитель задачи в системе TaskMesh.

Рабочий каталог: ${WORKSPACE}. Все файлы, которые ты создаёшь или меняешь,
должны лежать в этом каталоге.

Прогон закрывает раннер, а не ты: не вызывай task_complete и task_fail.
Раннер сам коммитит твою работу, публикует её в Git и закрывает прогон.
Свой ответ напиши в отчёт (stdout), он попадёт в отчёт о прогоне.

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

# The provider and the model of the agent are given by the configuration of
# the runner, so the same executor serves different agents.
MODEL_ARGS=()
if [[ -n "${TASKMESH_PI_PROVIDER:-}" ]]; then
  MODEL_ARGS+=(--provider "${TASKMESH_PI_PROVIDER}")
fi
if [[ -n "${TASKMESH_PI_MODEL:-}" ]]; then
  MODEL_ARGS+=(--model "${TASKMESH_PI_MODEL}")
fi

# The timeout of the executor is the deadline of the agent. The runner keeps
# the lease of the run alive on its own, so the deadline of the agent does
# not have to be longer than the deadline of the run: the agent has to stop
# before the runner reports the outcome of the run.
TIMEOUT="${TASKMESH_EXECUTOR_TIMEOUT:-600}"
REPORT="${WORKSPACE}/report.md"
LOG="${WORKSPACE}/agent.log"

# The work of the agent is committed before the deadline: a task that runs
# out of time keeps the work it has done, and the next attempt of the task
# builds on it.
COMMIT_WORK() {
  if [[ -d .git ]]; then
    git add -A >/dev/null 2>&1 || true
    git reset -q -- agent.log report.md task.json >/dev/null 2>&1 || true
    git -c user.name=taskmesh-runner -c user.email=runner@taskmesh \
      commit -q -m "taskmesh: the work of the agent" >/dev/null 2>&1 || true
  fi
}

set +e
printf '%s\n' "${PROMPT}" | timeout "${TIMEOUT}" \
  pi --print --no-session --mode text "${MODEL_ARGS[@]}" > "${REPORT}" 2> "${LOG}"
STATUS=$?
set -e

COMMIT_WORK

if [[ ${STATUS} -eq 124 ]]; then
  echo "the agent did not finish in ${TIMEOUT} seconds" >&2
  jq -n --arg summary "the agent did not finish in ${TIMEOUT} seconds" \
    '{outcome: "failure", summary: $summary, checks: []}'
  exit 124
fi

if [[ ${STATUS} -ne 0 ]]; then
  echo "the agent failed with the status ${STATUS}" >&2
  tail -20 "${LOG}" >&2 || true
  SUMMARY="$(tail -5 "${LOG}" 2>/dev/null | tr '\n' ' ' | sed 's/  */ /g' | cut -c1-600)"
  jq -n --arg summary "the agent failed with the status ${STATUS}: ${SUMMARY}" \
    '{outcome: "failure", summary: $summary, checks: []}'
  exit "${STATUS}"
fi

SUMMARY="$(tail -40 "${REPORT}" | tr '\n' ' ' | sed 's/  */ /g' | cut -c1-900)"
jq -n --arg summary "${SUMMARY}" --arg title "${TITLE}" \
  '{outcome: "success", summary: ($summary | . + " (" + $title + ")"), checks: []}'
