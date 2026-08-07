#!/usr/bin/env bash
# =============================================================================
# Initialise the Airflow home for SUKA: database, admin user, and a dags folder
# pointing at this repository.
#
#   bash scripts/airflow_init.sh
#
# Idempotent - safe to re-run.
# =============================================================================
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/env.sh"

log() { echo "[airflow] $*"; }

[ -x "$SUKA_PY_AIRFLOW" ] || { log "ERROR: Airflow venv missing - run scripts/setup_python_envs.sh"; exit 1; }

export AIRFLOW_HOME
mkdir -p "$AIRFLOW_HOME"
AIRFLOW_BIN="$SUKA_VENV_AIRFLOW/bin/airflow"

# The DAG shells out to the pipeline environment; make both discoverable.
export SUKA_REPO_ROOT SUKA_PYTHON="$SUKA_PY"

log "AIRFLOW_HOME=$AIRFLOW_HOME"
log "initialising metadata database ..."
"$AIRFLOW_BIN" db migrate >/dev/null 2>&1 || "$AIRFLOW_BIN" db init >/dev/null 2>&1 \
  || { log "ERROR: database init failed"; exit 1; }

# ------------------------------------------------------------------ config
CFG="$AIRFLOW_HOME/airflow.cfg"
if [ -f "$CFG" ]; then
  log "pointing dags_folder at $SUKA_REPO_ROOT/dags"
  sed -i "s|^dags_folder = .*|dags_folder = $SUKA_REPO_ROOT/dags|" "$CFG"
  # The bundled example DAGs bury the one DAG this project cares about.
  sed -i "s|^load_examples = .*|load_examples = False|" "$CFG"
  # The pipeline is a batch job; a paused DAG on creation avoids a surprise
  # run against an empty lakehouse the moment the scheduler starts.
  sed -i "s|^dags_are_paused_at_creation = .*|dags_are_paused_at_creation = True|" "$CFG"
  # Listen on loopback only. Airflow's default is 0.0.0.0, every interface,
  # and this project ships a known admin login so the DAG can be demonstrated.
  # On a shared network that combination hands anyone who finds port 8080 an
  # Admin session, and Airflow runs tasks through BashOperator - so it is
  # command execution on this machine, not just a dashboard.
  log "binding the web UI to 127.0.0.1 (Airflow defaults to all interfaces)"
  sed -i "s|^web_server_host = .*|web_server_host = 127.0.0.1|" "$CFG"
fi

# ------------------------------------------------------------------ admin user
if "$AIRFLOW_BIN" users list 2>/dev/null | grep -q "suka"; then
  log "admin user 'suka' already exists"
else
  log "creating admin user 'suka' (password: suka)"
  "$AIRFLOW_BIN" users create \
    --username suka --firstname SUKA --lastname Capstone \
    --role Admin --email suka@example.com --password suka >/dev/null 2>&1 \
    && log "user created" || log "NOTE: user creation skipped (may already exist)"
fi

log "checking the DAG imports cleanly ..."
"$AIRFLOW_BIN" dags list-import-errors 2>/dev/null | head -20
"$AIRFLOW_BIN" dags list 2>/dev/null | head -10

log "ready. Start the scheduler and webserver with scripts/airflow_start.sh"
