#!/usr/bin/env bash
# Запуск managed runner на узле без systemd.
#
# На узле без systemd процесс запускается через setsid: он переживает
# закрытие терминала, но не переживает перезапуск самого узла.
set -euo pipefail

cd /opt/taskmesh-runner
export TASKMESH_RUNNER_TOKEN="$(cat /opt/taskmesh-runner/token)"
exec setsid /opt/taskmesh-runner/taskmesh-runner \
  --config /opt/taskmesh-runner/config.json \
  >> /opt/taskmesh-runner/logs/runner.log 2>&1
