#!/usr/bin/env bash
# =============================================================================
# Shared environment for every SUKA shell script.
#   source scripts/env.sh
# =============================================================================

# Repo root = parent of scripts/
SUKA_REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
export SUKA_REPO_ROOT

# --- user-space toolchain (installed by scripts/setup_toolchain.sh) ----------
export SUKA_OPT="${SUKA_OPT:-$HOME/opt}"
export JAVA_HOME="${JAVA_HOME:-$SUKA_OPT/jdk}"
export KAFKA_HOME="${KAFKA_HOME:-$SUKA_OPT/kafka}"
export PATH="$HOME/.local/bin:$JAVA_HOME/bin:$KAFKA_HOME/bin:$PATH"

# --- virtual environments ----------------------------------------------------
# Kept on the Linux filesystem rather than under the repo: the repo may live on
# a Windows drive mounted through drvfs, where a venv containing tens of
# thousands of small files is painfully slow and SQLite locking is unreliable.
export SUKA_VENV="${SUKA_VENV:-$HOME/.venvs/suka}"
export SUKA_VENV_AIRFLOW="${SUKA_VENV_AIRFLOW:-$HOME/.venvs/suka-airflow}"
export SUKA_PY="$SUKA_VENV/bin/python"
export SUKA_PY_AIRFLOW="$SUKA_VENV_AIRFLOW/bin/python"

# --- Airflow -----------------------------------------------------------------
export AIRFLOW_HOME="${AIRFLOW_HOME:-$HOME/airflow-suka}"

# --- Kafka -------------------------------------------------------------------
export SUKA_KAFKA_DATA="${SUKA_KAFKA_DATA:-$HOME/.suka/kafka-logs}"
export SUKA_KAFKA_BOOTSTRAP_SERVERS="${SUKA_KAFKA_BOOTSTRAP_SERVERS:-localhost:9092}"

# --- project runtime ---------------------------------------------------------
export PYTHONPATH="$SUKA_REPO_ROOT/src${PYTHONPATH:+:$PYTHONPATH}"
export SUKA_DATA_ROOT="${SUKA_DATA_ROOT:-$SUKA_REPO_ROOT/data}"

# Hugging Face model cache - keep off the Windows mount for speed.
export HF_HOME="${HF_HOME:-$HOME/.cache/huggingface}"

# Quieten the model libraries. They write progress bars and an unauthenticated
# -requests notice to stderr on every load, which buries the pipeline's own
# output and, when the CLI is driven from Windows PowerShell, is enough for it
# to report a successful run as a failure.
export HF_HUB_DISABLE_PROGRESS_BARS="${HF_HUB_DISABLE_PROGRESS_BARS:-1}"
export HF_HUB_DISABLE_TELEMETRY="${HF_HUB_DISABLE_TELEMETRY:-1}"
# Read by huggingface_hub at import. Setting the level on the Python logger is
# not enough: the library configures its own child loggers explicitly, so a
# level set on the parent is bypassed.
export HF_HUB_VERBOSITY="${HF_HUB_VERBOSITY:-error}"
export TRANSFORMERS_VERBOSITY="${TRANSFORMERS_VERBOSITY:-error}"
export TOKENIZERS_PARALLELISM="${TOKENIZERS_PARALLELISM:-false}"

# Load .env if present (does not override anything already exported).
if [ -f "$SUKA_REPO_ROOT/.env" ]; then
  set -a
  # shellcheck disable=SC1091
  . "$SUKA_REPO_ROOT/.env"
  set +a
fi
