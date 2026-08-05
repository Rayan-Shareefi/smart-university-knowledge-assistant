"""Generate the walkthrough notebook.

The notebook is generated rather than hand-edited so it stays in step with the
code: cell sources live here as plain Python, get reviewed as plain Python, and
cannot drift into the unreadable JSON diffs that hand-edited `.ipynb` files
produce.

    python notebooks/build_notebook.py          # write the notebook
    python notebooks/build_notebook.py --run     # write it and execute it in place
"""

from __future__ import annotations

import sys
from pathlib import Path

import nbformat as nbf

NOTEBOOK = Path(__file__).resolve().parent / "01_pipeline_walkthrough.ipynb"
REPO_ROOT = Path(__file__).resolve().parents[1]


def md(text: str) -> nbf.NotebookNode:
    return nbf.v4.new_markdown_cell(text.strip())


def code(text: str) -> nbf.NotebookNode:
    return nbf.v4.new_code_cell(text.strip())


CELLS = [
    md("""
# Smart University Knowledge Assistant — pipeline walkthrough

Executed evidence for the SDAIA Academy *Modern Data Engineering for AI Systems*
capstone.

This notebook inspects the lakehouse **after** a real pipeline run and
demonstrates the behaviour the rubric asks to be proven. It reads the Delta
tables, the OpenLineage event log and the vector store that
`bash scripts/capture_evidence.sh` produced.

Run that script first; this notebook does not rebuild the pipeline.
"""),

    code("""
import json
import sys
from pathlib import Path

REPO_ROOT = Path.cwd().parent if Path.cwd().name == "notebooks" else Path.cwd()
sys.path.insert(0, str(REPO_ROOT / "src"))

import pandas as pd
pd.set_option("display.max_columns", 40)
pd.set_option("display.width", 200)
pd.set_option("display.max_colwidth", 70)

from suka.config import get_settings
from suka.lakehouse import delta_io

settings = get_settings()
print("data root:", settings.paths.data_root)
print("kafka    :", settings.kafka.bootstrap_servers)
print("embedding:", settings.rag.embedding_model)
print("reranker :", settings.rag.reranker_model)
"""),

    md("""
---
## 1. Ingestion — what arrived, and what was refused

The producer publishes one message per document plus a catalogue of
deliberately malformed ones. The consumer validates every message against the
`DocumentEnvelope` Pydantic contract before anything is written.
"""),

    code("""
bronze = delta_io.read_pandas(settings.paths.bronze_documents)
quarantine = delta_io.read_pandas(settings.paths.quarantine_documents)

print(f"Bronze     : {len(bronze):>4} rows  (append-only audit record)")
print(f"Quarantine : {len(quarantine):>4} rows  (never reached Bronze)")
print(f"Rejection rate: {100 * len(quarantine) / (len(bronze) + len(quarantine)):.1f}%")
print()
print("Source formats ingested:")
print(bronze["source_format"].value_counts().to_string())
"""),

    md("""
### Every contract clause, deliberately violated and caught

Each row below is one clause of the data contract. The producer broke it on
purpose; the consumer caught it and recorded *why*.
"""),

    code("""
caught = (
    quarantine
    .groupby(["injected_corruption", "rejection_stage"], dropna=False)
    .agg(records=("quarantine_id", "count"), reason=("rejection_reason", "first"))
    .reset_index()
    .sort_values("injected_corruption")
)
caught["reason"] = caught["reason"].str.slice(0, 88)
caught
"""),

    md("""
Note the two distinct `rejection_stage` values. A payload that is not parseable
JSON fails at `json_decode`, before Pydantic is ever reached; everything else
fails at `schema_validation`. Telling them apart matters when triaging: one is
a serialisation bug at the producer, the other is a contract disagreement.
"""),

    code("""
example = quarantine.iloc[0]
print("Quarantined record:", example["quarantine_id"])
print("Stage             :", example["rejection_stage"])
print("Failing fields    :", example["error_fields"])
print()
print("Full error detail recorded with the record:")
print(json.dumps(json.loads(example["error_details"]), indent=2)[:900])
"""),

    md("""
---
## 2. The Delta lakehouse

Bronze is append-only. Silver holds exactly one row per document and is
maintained by a real `MERGE` keyed on `doc_id`. Gold changes the grain.
"""),

    code("""
silver = delta_io.read_pandas(settings.paths.silver_documents)

print(f"Bronze rows        : {len(bronze)}")
print(f"Silver rows        : {len(silver)}")
print(f"Distinct doc_id    : {silver['doc_id'].nunique()}")
print()
print("Silver row count equals distinct doc_id count:",
      len(silver) == silver["doc_id"].nunique())
print("This is what the Silver quality gate asserts, and it is the check that")
print("proves the MERGE upserted rather than appended.")
"""),

    md("""
### The MERGE carries history forward

`revision_count` is incremented **from the target**, and `first_seen_at` is
preserved **from the target**, so a revised document keeps the date it was
first seen instead of looking brand new. `when_matched_update_all()` could not
express this.
"""),

    code("""
view = silver[["doc_id", "version", "revision_count", "first_seen_at", "last_updated_at"]]
revised = view[view["revision_count"] > 1].sort_values("doc_id")

if len(revised):
    print(f"{len(revised)} document(s) revised by a MERGE update:")
    display(revised)
    print()
    print("first_seen_at is earlier than last_updated_at for every revised row:",
          bool((revised["first_seen_at"] < revised["last_updated_at"]).all()))
else:
    print("No revisions yet. Run: suka produce --batch update && suka consume && suka silver")
"""),

    md("""
### The transaction log

Delta's commit history shows the MERGE operations and exactly how many rows
each one inserted and updated.
"""),

    code("""
history = delta_io.history(settings.paths.silver_documents, limit=10)
rows = []
for entry in history:
    metrics = entry.get("operationMetrics") or {}
    rows.append({
        "version": entry.get("version"),
        "operation": entry.get("operation"),
        "inserted": metrics.get("num_target_rows_inserted"),
        "updated": metrics.get("num_target_rows_updated"),
        "source_rows": metrics.get("num_source_rows"),
    })
pd.DataFrame(rows).sort_values("version")
"""),

    md("""
### Time travel

Every version is still readable, which is what makes an audit of "what did the
regulations say when this decision was made" possible.
"""),

    code("""
current = delta_io.current_version(settings.paths.silver_documents)
print(f"current version: {current}")
for v in range(0, current + 1):
    df = delta_io.read_pandas(settings.paths.silver_documents, version=v)
    print(f"  version {v}: {len(df)} documents")
"""),

    md("""
### Gold is a genuine aggregate, not a copy of Silver

Every Gold table is at a coarser grain than Silver.
"""),

    code("""
for name, path in settings.gold_tables.items():
    df = delta_io.read_pandas(path)
    print(f"gold.{name:<20} {len(df):>3} rows   (Silver has {len(silver)})")
"""),

    code("""
delta_io.read_pandas(settings.paths.gold_department_summary)[
    ["department", "document_count", "distinct_doc_types", "total_pages",
     "avg_words_per_document", "total_chunks"]
].sort_values("document_count", ascending=False)
"""),

    code("""
print("Corpus KPIs:")
display(delta_io.read_pandas(settings.paths.gold_corpus_kpis)[["metric", "value", "unit"]])

print("\\nIngestion quality, per batch - the only table where the accepted and")
print("rejected sides of the ingestion boundary are brought back together:")
display(delta_io.read_pandas(settings.paths.gold_ingestion_quality)[
    ["batch_id", "accepted_records", "rejected_records", "rejection_rate_pct", "top_rejection_field"]
])
"""),

    md("""
---
## 3. Schema enforcement, proven

A successful run cannot demonstrate this, because a successful run is one in
which it never fired. These write deliberately bad data to a throwaway copy of
Bronze.
"""),

    code("""
from suka import demos

for result in demos.demo_schema_enforcement(settings):
    mark = "PASS" if result.passed else "FAIL"
    print(f"[{mark}] {result.name}")
    print(f"       {result.detail}")
    for key, value in result.evidence.items():
        print(f"         {key}: {str(value)[:110]}")
    print()
"""),

    md("""
The last result is worth reading twice. delta-rs **does** accept a *castable*
string such as `"12"` in an integer column, casting it safely. Delta alone
therefore cannot catch a producer that has started emitting the wrong JSON
type — which is exactly why the strict Pydantic contract sits at the ingestion
boundary. The two layers cover different failures.
"""),

    md("""
---
## 4. Retrieval — hybrid search with RRF and reranking

Two retrievers that fail in different directions, fused on rank, then reranked
by a cross-encoder that reads the query and the chunk together.
"""),

    code("""
chunks = delta_io.read_pandas(settings.paths.silver_chunks)
print(f"{len(chunks)} chunks from {chunks['doc_id'].nunique()} documents")
print(f"mean {len(chunks) / chunks['doc_id'].nunique():.1f} chunks per document, "
      f"{chunks['chunk_chars'].mean():.0f} characters each")
print()
print("Chunks are section-aware, so each one knows where it came from:")
for path in chunks[chunks.doc_id == "SWE-CRS-001"]["section_path"].head(6):
    print("  ", path)
"""),

    code("""
from suka.rag.hybrid import hybrid_search

question = "How many credit hours is SWE 321 Software Architecture and Design?"
results, trace = hybrid_search(question, settings=settings)

print(f"Q: {question}")
print()
print(f"dense={trace.dense_hits}  bm25={trace.lexical_hits}  fused={trace.fused_candidates}"
      f"  reranked={trace.reranked}  returned={trace.returned}  (RRF k={trace.rrf_k})")
print()
pd.DataFrame([c.as_dict() for c in results])[
    ["chunk_id", "retrieved_by", "dense_rank", "lexical_rank", "rrf_score", "rerank_score"]
]
"""),

    md("""
`retrieved_by` shows which leg found each chunk. Chunks marked `bm25` only are
ones the dense retriever missed entirely — usually because the query contains a
rare literal token such as a course code, which is precisely the failure mode
BM25 exists to cover.
"""),

    code("""
from suka.rag.answer import answer_question

for q in [
    "What is the minimum attendance requirement for a course?",
    "What cumulative GPA is required for a merit scholarship?",
    "What happens after three consecutive academic warnings?",
]:
    answer = answer_question(q, settings=settings)
    print("Q:", q)
    print(answer.render())
    print("-" * 100)
"""),

    md("""
### It refuses rather than guessing

An assistant that invents a graduation requirement is worse than one that
admits it does not know.
"""),

    code("""
answer = answer_question("What is the university's policy on keeping pet rabbits in the laboratory?",
                         settings=settings)
print("answered:", answer.answered)
print(answer.text)
"""),

    md("""
### Measured against known answers

Twelve questions whose correct answers come from `corpus/CANONICAL_FACTS.md`.
The pipeline **fails** below 75% accuracy, so this is a gate, not a demo.
"""),

    code("""
report_path = REPO_ROOT / "evidence" / "rag_evaluation.json"
report = json.loads(report_path.read_text())

print(f"questions               : {report['questions']}")
print(f"answer accuracy         : {report['answer_accuracy']:.0%}")
print(f"citation rate           : {report['citation_rate']:.0%}")
print(f"retrieval recall        : {report['expected_doc_recall']:.0%}   (expected doc among retrieved chunks)")
print(f"citation recall         : {report.get('expected_doc_citation_recall', float('nan')):.0%}   (expected doc among CITED sources)")
print(f"threshold               : {report['min_accuracy_required']:.0%}")
print(f"passed                  : {report['passed']}")
print()
pd.DataFrame(report["results"])[
    ["question", "correct", "cited", "expected_doc_id", "retrieved_expected_doc", "cited_expected_doc"]
]
"""),

    md("""
---
## 5. Quality gates and lineage

A gate is only a gate if failing it stops the pipeline.
"""),

    code("""
from suka.quality.gate import run_named_gate

result = run_named_gate("silver", settings=settings, raise_on_failure=False)
print(result.summary_line())
print()
for outcome in result.outcomes:
    print(f"  [{'ok  ' if outcome.success else 'FAIL'}] {outcome.expectation:<48} {outcome.column or '<table>'}")
"""),

    md("""
`expect_column_values_to_be_unique(doc_id)` is not a generic null check. It is
the assertion that the MERGE upserted rather than appended, and it is what
would stop a duplicated document reaching the vector store and returning two
copies of every answer.

Here is that gate catching a deliberately corrupted Silver table:
"""),

    code("""
for result in demos.demo_gate_failure(settings):
    print(f"[{'PASS' if result.passed else 'FAIL'}] {result.name}")
    print(f"       {result.detail}")
    for key, value in result.evidence.items():
        print(f"         {key}: {str(value)[:150]}")
"""),

    md("""
### And the DAG genuinely stops

A raised exception failing a task is only half the claim. The other half is
that Airflow leaves everything downstream unrun. `evidence/logs/08_airflow_gate_failure.log`
is a real DAG run against a Silver table corrupted with a duplicate `doc_id`.
"""),

    code("""
log_path = REPO_ROOT / "evidence" / "logs" / "08_airflow_gate_failure.log"
if not log_path.exists():
    print("Not captured yet. Run: bash scripts/capture_evidence.sh")
else:
    import re
    outcomes = {}
    for state, task in re.findall(
        r"Marking task as (SUCCESS|FAILED|UPSTREAM_FAILED)\\. dag_id=[^,]*, task_id=([^,]*)",
        log_path.read_text(errors="replace"),
    ):
        outcomes.setdefault(task, state)

    order = ["begin", "produce_to_kafka", "consume_and_validate", "gate_bronze",
             "build_silver", "gate_silver", "build_chunks", "gate_chunks",
             "build_gold", "gate_gold", "build_indexes", "evaluate_rag",
             "lineage_report", "end"]
    for task in order:
        state = outcomes.get(task, "(never ran)")
        mark = {"SUCCESS": "  ok  ", "FAILED": " FAIL "}.get(state, "  --  ")
        print(f"  [{mark}] {task:<24} {state}")

    # `airflow dags test` does not write a marker for a task it never reached,
    # so absence from the log - not an UPSTREAM_FAILED state - is the signal.
    never_ran = [t for t in order if t not in outcomes]
    state = re.search(r"DagRun Finished:.*?(state=\\w+)", log_path.read_text(errors="replace"))
    print()
    print(f"{len(never_ran)} tasks never ran: {', '.join(never_ran)}")
    print(f"DAG run recorded as: {state.group(1) if state else 'unknown'}")
    print()
    print("The vector store was never rebuilt, so the assistant could not have")
    print("started answering from the corrupted table. And the run is recorded")
    print("as failed rather than quietly reported green.")
"""),

    md("""
### OpenLineage: START, COMPLETE and FAIL per stage
"""),

    code("""
from suka.lineage_report import load_events, summarise, render_text_report

events = load_events(settings.lineage.events_file)
summaries = summarise(events)
print(f"{len(events)} events across {len(summaries)} stage runs\\n")
print(render_text_report(summaries))
"""),

    code("""
for result in demos.demo_lineage_failure(settings):
    print(f"[{'PASS' if result.passed else 'FAIL'}] {result.name}")
    print(f"       {result.detail}")
    print(f"       error recorded: {result.evidence.get('error_message')}")
"""),

    md("""
### Dataset-level lineage graph

Derived purely from the emitted events, which is exactly what a Marquez server
would have received.
"""),

    code("""
from suka.lineage_report import render_mermaid
print(render_mermaid(summaries))
"""),

    md("""
---
## Summary

| Rubric deliverable | Demonstrated above |
|---|---|
| Ingestion (20) | Real Kafka producer and consumer; strict Pydantic contract; every clause violated and caught with its reason; rejects in both the DLQ topic and the quarantine table |
| Delta Lakehouse (25) | Bronze / Silver / Gold; real MERGE on `doc_id` carrying history forward; schema enforcement refusing three kinds of bad write; Gold at a coarser grain; time travel |
| RAG (25) | Section-aware chunking; ChromaDB; BM25; RRF at k=60; cross-encoder reranking; grounded answers with citations; 100% on a gold-standard question set |
| Orchestration (15) | 14-task Airflow DAG (see `evidence/logs/02_airflow_dag_run.log`) |
| Quality + Lineage (15) | Great Expectations gates that raise and halt the DAG; OpenLineage START / COMPLETE / FAIL with schema and data-quality facets |
"""),
]


def build() -> nbf.NotebookNode:
    nb = nbf.v4.new_notebook()
    nb.cells = CELLS
    nb.metadata = {
        "kernelspec": {"display_name": "Python 3", "language": "python", "name": "python3"},
        "language_info": {"name": "python", "version": "3.12"},
    }
    return nb


def main() -> int:
    nb = build()
    NOTEBOOK.parent.mkdir(parents=True, exist_ok=True)
    nbf.write(nb, NOTEBOOK)
    print(f"wrote {NOTEBOOK} ({len(nb.cells)} cells)")

    if "--run" in sys.argv:
        from nbclient import NotebookClient

        print("executing ...")
        client = NotebookClient(
            nb,
            timeout=1200,
            kernel_name="python3",
            resources={"metadata": {"path": str(NOTEBOOK.parent)}},
            allow_errors=False,
        )
        client.execute()
        nbf.write(nb, NOTEBOOK)
        print(f"executed and saved {NOTEBOOK}")

    return 0


if __name__ == "__main__":
    sys.exit(main())
