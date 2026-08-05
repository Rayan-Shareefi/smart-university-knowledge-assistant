#!/usr/bin/env bash
# =============================================================================
# Create the two Python virtual environments SUKA needs.
#
#   $SUKA_VENV          pipeline runtime (Kafka, Delta, RAG, GE, OpenLineage)
#   $SUKA_VENV_AIRFLOW  orchestration runtime (Apache Airflow only)
#
# They are separate because Airflow's constraint set and the ML stack
# (torch / chromadb / sentence-transformers) cannot be co-resolved.
#
#   bash scripts/setup_python_envs.sh
# =============================================================================
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/env.sh"

PY_VER="${PY_VER:-3.12}"
log() { echo "[pyenv] $*"; }

command -v uv >/dev/null 2>&1 || { log "ERROR: uv not found - run scripts/setup_toolchain.sh first"; exit 1; }

# ------------------------------------------------------------------ pipeline env
log "creating pipeline venv at $SUKA_VENV (python $PY_VER)"
uv venv --python "$PY_VER" "$SUKA_VENV" || { log "ERROR: venv creation failed"; exit 1; }

# CPU-only torch: the default PyPI wheel drags in ~2.5 GB of CUDA libraries
# that are useless here and make the install take many minutes.
log "installing CPU-only torch ..."
VIRTUAL_ENV="$SUKA_VENV" uv pip install \
  --index-url https://download.pytorch.org/whl/cpu torch \
  || { log "ERROR: torch install failed"; exit 1; }

log "installing pipeline requirements ..."
VIRTUAL_ENV="$SUKA_VENV" uv pip install -r "$SUKA_REPO_ROOT/requirements/pipeline.txt" \
  || { log "ERROR: pipeline requirements install failed"; exit 1; }

# The lock file is version-controlled evidence of what a real install resolved
# to. Overwriting it on every setup means anyone who follows the documented
# steps immediately has a dirty working tree. Refresh it deliberately instead:
#   REFRESH_LOCKS=1 bash scripts/setup_python_envs.sh
if [ "${REFRESH_LOCKS:-0}" = "1" ]; then
  log "refreshing pipeline lock file ..."
  VIRTUAL_ENV="$SUKA_VENV" uv pip freeze > "$SUKA_REPO_ROOT/requirements/pipeline.lock.txt"
else
  log "leaving requirements/pipeline.lock.txt untouched (REFRESH_LOCKS=1 to update)"
fi

# ------------------------------------------------------------------ airflow env
# Resolve the newest Airflow 2.x. The DAG uses the 2.x `schedule_interval`
# spelling taught in the course; Airflow 3 renamed it to `schedule`.
AIRFLOW_VER="${AIRFLOW_VER:-}"
if [ -z "$AIRFLOW_VER" ]; then
  AIRFLOW_VER="$(curl -fsSL https://pypi.org/pypi/apache-airflow/json \
    | "$SUKA_PY" -c 'import json,sys;v=[k for k in json.load(sys.stdin)["releases"] if k.startswith("2.") and all(c.isdigit() or c=="." for c in k)];v.sort(key=lambda s:[int(x) for x in s.split(".")]);print(v[-1])' 2>/dev/null)"
fi
[ -z "$AIRFLOW_VER" ] && AIRFLOW_VER="2.11.0"
log "target Apache Airflow version: $AIRFLOW_VER"

log "creating airflow venv at $SUKA_VENV_AIRFLOW (python $PY_VER)"
uv venv --python "$PY_VER" "$SUKA_VENV_AIRFLOW" || { log "ERROR: venv creation failed"; exit 1; }

CONSTRAINTS="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VER}/constraints-${PY_VER}.txt"
log "installing apache-airflow==$AIRFLOW_VER with constraints"
VIRTUAL_ENV="$SUKA_VENV_AIRFLOW" uv pip install \
  "apache-airflow==${AIRFLOW_VER}" python-dotenv --constraint "$CONSTRAINTS" \
  || { log "ERROR: airflow install failed"; exit 1; }

if [ "${REFRESH_LOCKS:-0}" = "1" ]; then
  log "refreshing airflow lock file ..."
  VIRTUAL_ENV="$SUKA_VENV_AIRFLOW" uv pip freeze > "$SUKA_REPO_ROOT/requirements/airflow.lock.txt"
fi

# ------------------------------------------------------------------ summary
echo "----- PYTHON ENVIRONMENTS -----"
echo "pipeline : $SUKA_PY"
"$SUKA_PY" -c "import kafka,pydantic,deltalake,chromadb,sentence_transformers,rank_bm25,great_expectations,openlineage.client,pypdf,docx; print('  all pipeline imports OK')" 2>&1 | tail -3
echo "airflow  : $SUKA_PY_AIRFLOW"
"$SUKA_PY_AIRFLOW" -c "import airflow; print('  airflow', airflow.__version__)" 2>&1 | tail -1
echo "----- DONE -----"
