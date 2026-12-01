#!/usr/bin/env bash
# Исполнитель managed-задачи на узле honor.
#
# Исполнитель получает описание задачи в task.json рабочего каталога и в
# стандартном вводе. Он выполняет работу в изолированном рабочем каталоге и
# печатает JSON с результатом:
#
#   {"outcome": "success", "summary": "...", "checks": [...]}
set -euo pipefail

WORKSPACE="${TASKMESH_WORKSPACE:-$PWD}"
TASK_FILE="$WORKSPACE/task.json"

if [[ ! -f "$TASK_FILE" ]]; then
  cat > "$TASK_FILE"
fi

TITLE="$(jq -r '.title // "task"' "$TASK_FILE")"
TASK_ID="$(jq -r '.task_id // "unknown"' "$TASK_FILE")"

echo "executor: the task $TASK_ID is started" >&2

# Работа исполнителя: здесь в реальном развёртывании живёт ИИ-агент.
# Песочница уже изолирует рабочий каталог и окружение.
REPORT="$WORKSPACE/report.md"
{
  echo "# $TITLE"
  echo
  echo "Задача: $TASK_ID"
  echo "Рабочий каталог: $WORKSPACE"
  echo "Время: $(date -u +%Y-%m-%dT%H:%M:%SZ)"
} > "$REPORT"

sleep 2

jq -nc --arg title "$TITLE" \
  '{outcome: "success",
    summary: ("the executor finished the task: " + $title),
    checks: [{name: "executor", status: "passed"}]}'
