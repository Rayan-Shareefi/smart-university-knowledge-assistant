#!/usr/bin/env bash
# =============================================================================
# Run the whole project from a clean slate and capture the output as evidence.
#
#   bash scripts/capture_evidence.sh
#
# Produces, under evidence/:
#   logs/          raw stdout from every stage, including the Airflow DAG run
#   *.md, *.json   snapshots of what the pipeline actually produced
#
# Takes roughly five minutes. Everything is destroyed and rebuilt, including
# the Kafka log directories, so the numbers in the logs are reproducible.
# =============================================================================
set -uo pipefail

HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/env.sh"

cd "$SUKA_REPO_ROOT" || exit 1
LOGS="$SUKA_REPO_ROOT/evidence/logs"
mkdir -p "$LOGS"

suka() { PYTHONPATH="$SUKA_REPO_ROOT/src" "$SUKA_PY" -m suka.cli "$@"; }
step() { echo; echo "=============== $* ==============="; }

# ------------------------------------------------------------------ 0. clean slate
step "0. Resetting to a clean slate"
bash "$HERE/kafka_stop.sh" --purge >/dev/null 2>&1
bash "$HERE/kafka_start.sh" 2>&1 | tee "$LOGS/00_kafka_start.log" | tail -6
suka reset --all 2>&1 | tail -2

# ------------------------------------------------------------------ 1. corpus
step "1. Rendering the corpus"
suka build-corpus 2>&1 | tee "$LOGS/01_build_corpus.log" | tail -3

# ------------------------------------------------------------------ 2. full DAG
step "2. Running the full pipeline as an Airflow DAG"
export AIRFLOW_HOME SUKA_REPO_ROOT SUKA_PYTHON="$SUKA_PY"
"$SUKA_VENV_AIRFLOW/bin/airflow" dags test suka_document_pipeline 2026-08-05 \
  > "$LOGS/02_airflow_dag_run.log" 2>&1
DAG_EXIT=$?
echo "airflow dags test exit code: $DAG_EXIT"
grep -oE "Marking task as (SUCCESS|FAILED)\. dag_id=[^,]*, task_id=[^,]*" "$LOGS/02_airflow_dag_run.log" \
  | sed -E 's/Marking task as (\w+)\..*task_id=(.*)/  \1  \2/' | sort -u -k2

# ------------------------------------------------------------------ 3. MERGE
step "3. Ingesting the update batch to drive the Silver MERGE"
{
  echo "--- Silver before the update batch ---"
  suka status
  echo
  echo "--- Producing the update batch (3 revisions + 2 new documents) ---"
  suka produce --batch update --no-invalid
  suka consume
  suka gate bronze
  suka silver
  suka gate silver
  echo
  echo "--- Rebuilding everything downstream of Silver ---"
  suka chunk
  suka gate chunks
  suka gold
  suka gate gold
  suka index
  suka evaluate
  echo
  echo "--- Silver after the update batch ---"
  suka status
  suka history silver
} 2>&1 | tee "$LOGS/03_merge_update_batch.log" \
  | grep -E "MERGE|Silver:|Consumed|Published|^\[PASS|^\[FAIL|RAG evaluation|^ *[a-z_.]+ +[0-9]+ +[0-9]+$" | tail -30

# ------------------------------------------------------------------ 4. failure paths
step "4. Proving the failure paths"
suka demo 2>&1 | tee "$LOGS/04_failure_paths.log" | grep -E "^[a-z_]+ +(yes|NO)|All failure paths|ERROR"

# ------------------------------------------------------------------ 5. tests
step "5. Test suite"
PYTHONPATH="$SUKA_REPO_ROOT/src" "$SUKA_PY" -m pytest tests/ -q \
  2>&1 | tee "$LOGS/05_pytest.log" | tail -3

# ------------------------------------------------------------------ 6. snapshots
step "6. Capturing snapshots"
suka lineage-report 2>&1 | tee "$LOGS/06_lineage_report.log" | tail -20
suka evidence 2>&1 | tail -6
suka status 2>&1 | tee "$LOGS/07_final_status.log" | tail -18

step "Done - see evidence/"
