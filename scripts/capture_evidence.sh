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

# Initialise the Airflow metadata database if it is not there. Without this the
# DAG run fails instantly with "You need to initialize the database", and -
# because the output is redirected to a log - the failure is easy to miss and
# every later step silently runs against a pipeline that never executed.
if [ ! -f "$AIRFLOW_HOME/airflow.db" ] || [ ! -f "$AIRFLOW_HOME/airflow.cfg" ]; then
  echo "  Airflow is not initialised yet; doing that first."
  bash "$HERE/airflow_init.sh" > "$LOGS/02a_airflow_init.log" 2>&1 \
    || { echo "  ERROR: airflow init failed, see $LOGS/02a_airflow_init.log"; exit 1; }
fi

"$SUKA_VENV_AIRFLOW/bin/airflow" dags test suka_document_pipeline 2026-08-05 \
  > "$LOGS/02_airflow_dag_run.log" 2>&1
DAG_EXIT=$?
echo "airflow dags test exit code: $DAG_EXIT"

if grep -q "You need to initialize the database" "$LOGS/02_airflow_dag_run.log" 2>/dev/null; then
  echo "  ERROR: Airflow database is not usable; the DAG did not run."
  exit 1
fi
grep -oE "Marking task as (SUCCESS|FAILED)\. dag_id=[^,]*, task_id=[^,]*" "$LOGS/02_airflow_dag_run.log" \
  | sed -E 's/Marking task as (\w+)\..*task_id=(.*)/  \1  \2/' | sort -u -k2

# ------------------------------------------------------------------ 2b. idempotent re-run
step "2b. Re-running the identical batch: the MERGE must be a no-op"
echo "  Bronze is append-only so it grows. Silver must not change at all:"
echo "  nothing inserted, nothing updated, and no new Delta version."
{
  echo "### Silver Delta history BEFORE the repeat run"
  suka history silver --limit 3
  echo
  echo "### Row counts BEFORE"
  suka status
  echo
  echo "### Publishing and consuming the identical corpus a second time"
  suka produce --no-invalid
  suka consume
  suka silver
  echo
  echo "### Silver Delta history AFTER the repeat run"
  suka history silver --limit 3
  echo
  echo "### Row counts AFTER"
  suka status
} > "$LOGS/02b_idempotent_rerun.log" 2>&1

grep -oE "MERGE inserted [0-9]+ and updated [0-9]+ rows \([0-9]+ source rows evaluated\)" \
  "$LOGS/02b_idempotent_rerun.log" | tail -1 | sed 's/^/    Silver: /'
grep -oE "appended [0-9]+ rows to documents -> version [0-9]+" \
  "$LOGS/02b_idempotent_rerun.log" | tail -1 | sed 's/^/    Bronze: /'
if grep -qE "MERGE inserted 0 and updated 0 rows" "$LOGS/02b_idempotent_rerun.log"; then
  echo "    -> unchanged content produced no Silver write, as designed"
else
  echo "    WARNING: the repeat run changed Silver; the change predicate is not suppressing no-ops"
fi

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

# ------------------------------------------------------------------ 4b. a DAG that halts
step "4b. Proving a failed gate halts the Airflow DAG"
echo "  Corrupting Silver with a duplicate doc_id, then running the DAG again."
echo "  The Silver gate must fail and every downstream task must stay unrun."
{
  suka inject-fault duplicate-doc-id
  echo
  "$SUKA_VENV_AIRFLOW/bin/airflow" dags test suka_document_pipeline 2026-08-06
} > "$LOGS/08_airflow_gate_failure.log" 2>&1

echo "  Task outcomes from that run:"
if ! grep -qE "Marking task as (SUCCESS|FAILED|UPSTREAM_FAILED)" "$LOGS/08_airflow_gate_failure.log"; then
  echo "    ERROR: the DAG did not run at all. Last lines of the log:"
  tail -5 "$LOGS/08_airflow_gate_failure.log" | sed 's/^/      /'
  exit 1
fi
grep -oE "Marking task as (SUCCESS|FAILED|UPSTREAM_FAILED)\. dag_id=[^,]*, task_id=[^,]*" \
  "$LOGS/08_airflow_gate_failure.log" \
  | sed -E 's/Marking task as (\w+)\..*task_id=(.*)/    \1  \2/' | sort -u -k2

if grep -qE "Marking task as FAILED.*task_id=gate_silver" "$LOGS/08_airflow_gate_failure.log"; then
  echo "    -> gate_silver FAILED, as intended"
else
  echo "    WARNING: gate_silver did not fail; the corruption may not have survived"
fi

# Everything downstream of the gate must be absent from the task markers: not
# failed, not skipped, simply never run.
for t in build_chunks gate_chunks build_gold gate_gold build_indexes evaluate_rag; do
  if grep -qE "Marking task as [A-Z_]+\. dag_id=[^,]*, task_id=$t\b" "$LOGS/08_airflow_gate_failure.log"; then
    echo "    WARNING: $t ran even though the gate failed"
  else
    echo "    -> $t never ran"
  fi
done

# And the run itself must be recorded as failed, not quietly reported as green.
echo -n "    DAG run state: "
grep -oE "DagRun Finished:.*state=[a-z]+" "$LOGS/08_airflow_gate_failure.log" \
  | tail -1 | grep -oE "state=[a-z]+" || echo "(not found)"

# Rebuild the lakehouse so the snapshots below describe a healthy pipeline in
# exactly the state steps 2 and 3 produced. Replaying both batches matters: a
# shortcut that re-ingested only the initial batch, or skipped the injected
# malformed records, would leave the snapshots contradicting the logs - an
# empty quarantine table next to a log reporting twelve rejections.
echo "  Rebuilding the lakehouse to the state steps 2 and 3 left it in ..."
{
  suka reset
  suka pipeline                                   # initial batch, invalid records included
  suka produce --batch update --no-invalid        # 3 revisions + 2 new documents
  suka consume
  suka silver
  suka chunk
  suka gold
  suka index
} > "$LOGS/09_rebuild_after_fault.log" 2>&1

suka gate silver 2>&1 | grep -E "^\[PASS|^\[FAIL" | sed 's/^/    after rebuild: /'
suka status 2>&1 | grep -E "silver.documents|quarantine.documents" | sed 's/^/    /'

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
