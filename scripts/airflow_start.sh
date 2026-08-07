#!/usr/bin/env bash
# =============================================================================
# Start the Airflow scheduler and webserver in the background.
#   bash scripts/airflow_start.sh        # UI on http://localhost:8080 (suka/suka)
#   bash scripts/airflow_stop.sh
# =============================================================================
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/env.sh"

log() { echo "[airflow] $*"; }
AIRFLOW_BIN="$SUKA_VENV_AIRFLOW/bin/airflow"
RUN_DIR="$HOME/.suka"
mkdir -p "$RUN_DIR"

export AIRFLOW_HOME SUKA_REPO_ROOT
export SUKA_PYTHON="$SUKA_PY"

[ -f "$AIRFLOW_HOME/airflow.cfg" ] || { log "ERROR: run scripts/airflow_init.sh first"; exit 1; }

start_component () {
  local name="$1"; shift
  local pidfile="$RUN_DIR/airflow-$name.pid"
  if [ -f "$pidfile" ] && kill -0 "$(cat "$pidfile")" 2>/dev/null; then
    log "$name already running (pid $(cat "$pidfile"))"
    return
  fi
  nohup "$@" > "$RUN_DIR/airflow-$name.out" 2>&1 &
  echo $! > "$pidfile"
  log "$name started (pid $(cat "$pidfile")), log: $RUN_DIR/airflow-$name.out"
}

start_component scheduler "$AIRFLOW_BIN" scheduler

# Bind the UI to the loopback interface only.
#
# Airflow defaults web_server_host to 0.0.0.0, which listens on every network
# interface. This project ships a known admin login (suka/suka, documented in
# the README so the DAG can be demonstrated), so on a shared network - campus
# wifi, a café, a hotel - anyone who found port 8080 could sign in as Admin.
# Airflow runs its tasks through BashOperator, so that is not just read access
# to a dashboard; it is arbitrary command execution on this machine.
#
# 127.0.0.1 makes the UI reachable from this computer and nowhere else, which
# is all a local demonstration needs.
start_component webserver "$AIRFLOW_BIN" webserver --hostname 127.0.0.1 --port 8080

log "waiting for the webserver ..."
for _ in $(seq 1 45); do
  if curl -sS -o /dev/null --max-time 2 http://localhost:8080/health 2>/dev/null; then
    log "UI ready at http://localhost:8080 (username suka, password suka)"
    exit 0
  fi
  sleep 1
done
log "webserver did not answer within 45s; check $RUN_DIR/airflow-webserver.out"
