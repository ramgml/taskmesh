#!/usr/bin/env bash
# Install and start the TaskMesh managed runner on a node.
#
# The script copies the runner, writes its configuration, stores the token
# with restrictive permissions and starts the runner in the background. On a
# node without systemd the runner lives as long as the node does: it has to
# be started again after a reboot.
#
#   ./deploy/runner/install.sh --url https://taskmesh.example.com \
#       --token-file ./runner.token
set -euo pipefail

INSTALL_DIR="${TASKMESH_RUNNER_DIR:-/opt/taskmesh-runner}"
SERVER_URL=""
TOKEN_FILE=""
RUNNER_BINARY=""
EXECUTOR=""
START=1

usage() {
  cat >&2 <<'USAGE'
usage: install.sh --url URL --token-file FILE [options]

options:
  --url URL           base URL of the TaskMesh API
  --token-file FILE   file with the bearer token of the runner identity
  --dir DIR           installation directory (default /opt/taskmesh-runner)
  --binary FILE       runner binary to install (default ./bin/taskmesh-runner)
  --executor FILE     executor of the tasks (default the bundled example)
  --no-start          install without starting the runner
USAGE
  exit 1
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --url) SERVER_URL="$2"; shift 2 ;;
    --token-file) TOKEN_FILE="$2"; shift 2 ;;
    --dir) INSTALL_DIR="$2"; shift 2 ;;
    --binary) RUNNER_BINARY="$2"; shift 2 ;;
    --executor) EXECUTOR="$2"; shift 2 ;;
    --no-start) START=0; shift ;;
    -h|--help) usage ;;
    *) echo "unknown option: $1" >&2; usage ;;
  esac
done

if [[ -z "$SERVER_URL" || -z "$TOKEN_FILE" ]]; then
  usage
fi
if [[ ! -f "$TOKEN_FILE" ]]; then
  echo "the token file does not exist: $TOKEN_FILE" >&2
  exit 1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "$SCRIPT_DIR/../.." && pwd)"

if [[ -z "$RUNNER_BINARY" ]]; then
  RUNNER_BINARY="$REPO_DIR/bin/taskmesh-runner"
fi
if [[ ! -x "$RUNNER_BINARY" ]]; then
  echo "the runner binary is missing: $RUNNER_BINARY" >&2
  echo "build it with: make build" >&2
  exit 1
fi
if [[ -z "$EXECUTOR" ]]; then
  EXECUTOR="$SCRIPT_DIR/executor.example.sh"
fi

echo "installing the runner into $INSTALL_DIR"
mkdir -p "$INSTALL_DIR/workspaces" "$INSTALL_DIR/logs"

install -m 0755 "$RUNNER_BINARY" "$INSTALL_DIR/taskmesh-runner"
install -m 0700 "$EXECUTOR" "$INSTALL_DIR/executor.sh"
install -m 0700 "$SCRIPT_DIR/run.sh" "$INSTALL_DIR/run.sh"

# The token never lands in the configuration file.
install -m 0600 "$TOKEN_FILE" "$INSTALL_DIR/token"

cat > "$INSTALL_DIR/config.json" <<JSON
{
  "server_url": "$SERVER_URL",
  "workspace_root": "$INSTALL_DIR/workspaces",
  "executor": "$INSTALL_DIR/executor.sh",
  "isolation": "bubblewrap",
  "heartbeat_interval": "20s",
  "lease_seconds": 300,
  "poll_interval": "5s",
  "timeout": "1800s"
}
JSON
chmod 0600 "$INSTALL_DIR/config.json"

echo "the runner is installed"
"$INSTALL_DIR/taskmesh-runner" --version

if [[ "$START" == "1" ]]; then
  echo "starting the runner"
  setsid -f "$INSTALL_DIR/run.sh" < /dev/null > /dev/null 2>&1
  sleep 2
  echo "the log of the runner: $INSTALL_DIR/logs/runner.log"
fi
