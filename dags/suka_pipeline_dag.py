"""Airflow DAG for the Smart University Knowledge Assistant pipeline.

    produce -> consume -> gate_bronze -> build_silver -> gate_silver
            -> build_chunks -> gate_chunks -> build_gold -> gate_gold
            -> build_indexes -> evaluate_rag -> lineage_report

Two things are worth calling out.

**How a failed gate halts the pipeline.** Each gate is its own task running
`suka gate <layer>`, which exits non-zero when the Great Expectations suite
fails. Airflow's default `all_success` trigger rule means a failed task leaves
every downstream task in the `upstream_failed` state, unrun. So a bad Silver
table stops the run *before* chunks are built, before the vector store is
rebuilt, and before the assistant could start answering from corrupt data.
Nothing about that is custom logic; it is Airflow's own dependency semantics.

**Why tasks shell out.** The stages run through BashOperator into a separate
virtual environment. Apache Airflow's constraint set cannot be co-resolved with
the pipeline's ML stack (torch, chromadb, sentence-transformers), so the two
live in separate environments. Shelling out also keeps this DAG file importable
by the scheduler in milliseconds: the scheduler parses it constantly, and it
must not be made to import torch to do so.

The final `lineage_report` task uses `all_done` so the lineage summary is still
produced for a failed run, which is exactly when someone needs to read it.
"""

from __future__ import annotations

import os
import shlex
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator

# --------------------------------------------------------------------------- config
# Set these in the Airflow environment (or airflow.cfg env vars) to point the
# DAG at a checkout and a Python environment.
REPO_ROOT = os.environ.get("SUKA_REPO_ROOT", str(Path(__file__).resolve().parents[1]))

# `os.environ.get(key, default)` evaluates its default eagerly, so writing
# os.environ['HOME'] inline would raise KeyError while *parsing this file* on
# any host where HOME is unset - systemd units and slim containers, typically -
# even when SUKA_PYTHON is set. The DAG would then never appear in the UI at
# all. Path.home() falls back to the password database instead of raising.
PYTHON_BIN = os.environ.get("SUKA_PYTHON") or str(Path.home() / ".venvs" / "suka" / "bin" / "python")

DEFAULT_ARGS = {
    "owner": "suka",
    "depends_on_past": False,
    "email_on_failure": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def stage(
    task_id: str,
    command: str,
    *,
    dag: DAG,
    trigger_rule: str = "all_success",
    retries: int | None = None,
) -> BashOperator:
    """One pipeline stage, run through the pipeline virtual environment.

    Paths are shell-quoted: a checkout under "C:\\Users\\My Name\\..." reaches
    WSL as a path containing a space, which would otherwise split into two
    arguments and fail with a confusing "No such file or directory".
    """
    repo = shlex.quote(REPO_ROOT)
    python = shlex.quote(PYTHON_BIN)
    return BashOperator(
        task_id=task_id,
        bash_command=(
            f"cd {repo} && "
            f"PYTHONPATH={repo}/src "
            f'SUKA_PIPELINE_RUN_ID="{{{{ run_id }}}}" '
            f"{python} -m suka.cli {command}"
        ),
        trigger_rule=trigger_rule,
        retries=retries,
        dag=dag,
    )


with DAG(
    dag_id="suka_document_pipeline",
    description="Kafka to Delta to RAG pipeline for the Najd University knowledge assistant",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2025, 1, 1),
    # Documents are republished by the deanships on a daily cycle.
    schedule_interval="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["sdaia", "capstone", "kafka", "delta", "rag"],
    doc_md=__doc__,
) as dag:

    begin = EmptyOperator(task_id="begin")

    # ---------------------------------------------------------------- corpus
    build_corpus = stage("build_corpus", "build-corpus", dag=dag)
    build_corpus.doc_md = (
        "Render the authored Markdown corpus into the PDF, DOCX and Markdown "
        "files the producer reads. `data/` is git-ignored because it is "
        "generated, so without this task the DAG fails at `produce_to_kafka` "
        "on a fresh clone with a missing manifest."
    )

    # ---------------------------------------------------------------- ingestion
    produce = stage(
        "produce_to_kafka",
        "produce",
        dag=dag,
    )
    produce.doc_md = (
        "Read the rendered corpus and publish one message per document to "
        "`suka.documents.raw`, keyed by `doc_id`. Deliberately malformed "
        "records are injected so the rejection path is exercised on every run."
    )

    consume = stage(
        "consume_and_validate",
        "consume",
        dag=dag,
    )
    consume.doc_md = (
        "Validate every message against the `DocumentEnvelope` Pydantic "
        "contract. Valid records are appended to Bronze; invalid ones go to "
        "the dead-letter topic and the quarantine Delta table with the reason "
        "they failed. Kafka offsets are committed only after the Delta write."
    )

    # Gates get no retries. They fail on deterministic bad data, so retrying
    # only delays the failure by the retry interval and makes the DAG look
    # flaky when it is in fact working exactly as designed.
    gate_bronze = stage("gate_bronze", "gate bronze", dag=dag, retries=0)
    gate_bronze.doc_md = (
        "Great Expectations suite over Bronze. A failure here stops the run "
        "before any document is promoted to Silver."
    )

    # ---------------------------------------------------------------- lakehouse
    build_silver = stage("build_silver", "silver", dag=dag)
    build_silver.doc_md = (
        "Clean and deduplicate Bronze, then MERGE into Silver on `doc_id`. "
        "Revisions update the existing row and carry `first_seen_at` forward; "
        "unseen documents are inserted."
    )

    gate_silver = stage("gate_silver", "gate silver", dag=dag, retries=0)
    gate_silver.doc_md = (
        "Asserts one row per `doc_id`, which is the check that the MERGE "
        "upserted rather than appended. A duplicate here would otherwise reach "
        "the vector store and return every answer twice."
    )

    build_chunks = stage("build_chunks", "chunk", dag=dag)
    gate_chunks = stage("gate_chunks", "gate chunks", dag=dag, retries=0)

    build_gold = stage("build_gold", "gold", dag=dag)
    build_gold.doc_md = (
        "Rebuild the Gold aggregates: per department, per document type, "
        "corpus-wide KPIs, and per-batch ingestion quality."
    )

    gate_gold = stage("gate_gold", "gate gold", dag=dag, retries=0)

    # ---------------------------------------------------------------- rag
    build_indexes = stage("build_indexes", "index", dag=dag)
    build_indexes.doc_md = (
        "Embed the chunks into ChromaDB and build the BM25 lexical index. "
        "Both are built in the same task so they cannot drift apart."
    )

    evaluate_rag = stage("evaluate_rag", "evaluate", dag=dag)
    evaluate_rag.doc_md = (
        "Answer the gold-standard question set and check accuracy, citation "
        "rate and whether the document holding each answer was retrieved. "
        "Fails below 75% accuracy, so a change that breaks retrieval breaks "
        "the run."
    )

    # ---------------------------------------------------------------- reporting
    lineage_report = stage(
        "lineage_report",
        "lineage-report",
        dag=dag,
        # Runs whether or not the pipeline succeeded: a failed run is exactly
        # when the lineage summary needs to exist.
        trigger_rule="all_done",
    )

    # `end` keeps the default all_success rule and depends on the last real
    # stage as well as on the report.
    #
    # This matters more than it looks. With `end` set to all_done and chained
    # only after `lineage_report`, it succeeded no matter what, and since it was
    # the DAG's only leaf the whole run was recorded as `state=success` even
    # when a quality gate had failed and half the pipeline never ran. A DAG that
    # reports success while a gate is failing is worse than no gate at all: no
    # alert fires and nobody looks. Depending on `evaluate_rag` directly means a
    # failure anywhere upstream leaves `end` in `upstream_failed`, and the DAG
    # run is correctly recorded as failed.
    end = EmptyOperator(task_id="end")

    (
        begin
        >> build_corpus
        >> produce
        >> consume
        >> gate_bronze
        >> build_silver
        >> gate_silver
        >> build_chunks
        >> gate_chunks
        >> build_gold
        >> gate_gold
        >> build_indexes
        >> evaluate_rag
    )

    # The report branches off with all_done, so it is still produced for a
    # failed run, which is exactly when it needs to exist.
    evaluate_rag >> lineage_report
    [evaluate_rag, lineage_report] >> end
