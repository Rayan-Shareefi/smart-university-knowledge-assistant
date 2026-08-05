"""Command-line entry point for every pipeline stage.

Each stage is a separate subcommand that exits non-zero on failure. That is the
contract with Airflow: the DAG runs these commands through BashOperator tasks,
and a non-zero exit becomes a failed task, which under the default
`all_success` trigger rule leaves every downstream task unrun. The quality
gates halt the pipeline through exactly that mechanism, with no orchestration
logic of our own.

    python -m suka.cli build-corpus
    python -m suka.cli produce
    python -m suka.cli consume
    python -m suka.cli gate bronze
    ...
    python -m suka.cli ask "What is the minimum attendance requirement?"
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from . import logging_utils
from .config import get_settings


def _emit(payload: dict[str, Any], *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, default=str))


# --------------------------------------------------------------------------- stages
def cmd_build_corpus(args: argparse.Namespace) -> int:
    from .corpus import build_all

    result = build_all(clean=not args.no_clean)
    print(f"Rendered {len(result['initial'])} initial documents and {len(result['update'])} update documents.")
    for entry in result["initial"]:
        print(f"  {entry['doc_id']:<14} {entry['format']:<5} {entry['bytes']:>7} bytes  {entry['title']}")
    if result["update"]:
        print("Update batch:")
        for entry in result["update"]:
            print(f"  {entry['doc_id']:<14} {entry['format']:<5} {entry['bytes']:>7} bytes  {entry['title']}")
    _emit({"initial": len(result["initial"]), "update": len(result["update"])}, as_json=args.json)
    return 0


def cmd_produce(args: argparse.Namespace) -> int:
    from .ingestion.producer import produce_documents

    settings = get_settings()
    source = settings.paths.raw_documents_update if args.batch == "update" else settings.paths.raw_documents

    result = produce_documents(
        source_dir=source, inject_invalid=not args.no_invalid, settings=settings
    )
    print(
        f"Published {result.total} messages to {result.topic}: "
        f"{result.valid_sent} valid, {result.invalid_sent} contract violations, "
        f"{result.malformed_json_sent} malformed JSON."
    )
    if result.corruptions_used:
        print(f"Corruptions injected: {', '.join(result.corruptions_used)}")
    _emit(result.as_dict(), as_json=args.json)
    return 0


def cmd_consume(args: argparse.Namespace) -> int:
    from .ingestion.consumer import consume_and_validate

    result = consume_and_validate()
    print(
        f"Consumed {result.consumed} messages: {result.accepted} accepted into Bronze "
        f"(v{result.bronze_version}), {result.rejected} quarantined "
        f"(v{result.quarantine_version}), rejection rate {result.rejection_rate_pct}%."
    )
    if result.corruptions_caught:
        print("Contract violations caught, by injected corruption:")
        for name, count in result.corruptions_caught.items():
            print(f"  {name:<32} {count}")
    _emit(result.as_dict(), as_json=args.json)

    if result.consumed == 0:
        print("ERROR: no messages were consumed. Was `produce` run, and is the broker up?", file=sys.stderr)
        return 1
    return 0


def cmd_silver(args: argparse.Namespace) -> int:
    from .lakehouse.silver import build_silver

    result = build_silver()
    print(
        f"Silver: {result['bronze_rows']} Bronze rows deduplicated to {result['deduplicated_to']}, "
        f"table now holds {result['silver_rows']} documents (Delta version {result['version']})."
    )
    if result.get("operation") == "merge":
        print(
            f"  MERGE inserted {result.get('num_target_rows_inserted')} and "
            f"updated {result.get('num_target_rows_updated')} rows "
            f"({result.get('num_source_rows')} source rows evaluated)."
        )
    else:
        print(f"  Initial load: {result.get('num_target_rows_inserted')} rows created.")
    _emit(result, as_json=args.json)
    return 0


def cmd_chunk(args: argparse.Namespace) -> int:
    from .rag.chunking import build_chunks

    result = build_chunks()
    print(
        f"Chunked {result['documents']} documents into {result['chunks']} chunks "
        f"(mean {result['avg_chunks_per_document']} per document, {result['avg_chunk_chars']} chars each)."
    )
    _emit(result, as_json=args.json)
    return 0


def cmd_gold(args: argparse.Namespace) -> int:
    from .lakehouse.gold import build_gold

    result = build_gold()
    print("Gold aggregates rebuilt:")
    for name, stats in result.items():
        print(f"  {name:<22} {stats['rows']:>4} rows  (Delta version {stats['delta_version']})")
    _emit(result, as_json=args.json)
    return 0


def cmd_gate(args: argparse.Namespace) -> int:
    from .quality.gate import QualityGateFailed, run_named_gate

    try:
        result = run_named_gate(args.name)
    except QualityGateFailed as exc:
        print(f"QUALITY GATE FAILED: {exc}", file=sys.stderr)
        return 1

    print(result.summary_line())
    for outcome in result.outcomes:
        mark = "ok  " if outcome.success else "FAIL"
        column = outcome.column or "<table>"
        print(f"  [{mark}] {outcome.expectation:<46} {column}")
    _emit(result.as_dict(), as_json=args.json)
    return 0


def cmd_index(args: argparse.Namespace) -> int:
    from .rag.indexing import build_indexes

    result = build_indexes()
    print(
        f"Indexed {result['chunks']} chunks: {result['vectors']} vectors of dimension "
        f"{result['dimension']} in Chroma collection '{result['collection']}' "
        f"({result['embedding_model']}), plus a {result['bm25_documents']}-document BM25 index."
    )
    _emit(result, as_json=args.json)
    return 0


def cmd_evaluate(args: argparse.Namespace) -> int:
    from .rag.evaluation import evaluate

    settings = get_settings()
    try:
        report = evaluate(raise_on_failure=not args.no_fail)
    except RuntimeError as exc:
        print(f"RAG EVALUATION FAILED: {exc}", file=sys.stderr)
        return 1

    print(report.summary_line())
    print()
    for result in report.results:
        mark = "ok  " if result.correct else "MISS"
        print(f"  [{mark}] {result.question}")
        print(f"         {result.answer[:150]}")
        print(f"         cited: {', '.join(result.cited_doc_ids) or 'none'} (expected {result.expected_doc_id})")

    settings.paths.evidence.mkdir(parents=True, exist_ok=True)
    out = settings.paths.evidence / "rag_evaluation.json"
    out.write_text(json.dumps(report.as_dict(), indent=2, default=str), encoding="utf-8")
    print(f"\nWrote {out}")
    _emit(report.as_dict(), as_json=args.json)
    return 0


def cmd_ask(args: argparse.Namespace) -> int:
    from .rag.answer import answer_question

    answer = answer_question(args.question, top_n=args.top_n)
    print()
    print(f"Q: {answer.question}")
    print()
    print(answer.render())

    if args.explain and answer.trace:
        print()
        print("Retrieval trace:")
        t = answer.trace
        print(
            f"  dense={t.dense_hits} bm25={t.lexical_hits} fused={t.fused_candidates} "
            f"reranked={t.reranked} returned={t.returned} (RRF k={t.rrf_k})"
        )
        print(f"  {'CHUNK':<22} {'VIA':<11} {'DENSE':>6} {'BM25':>7} {'RRF':>9} {'RERANK':>8}")
        for c in answer.contexts:
            print(
                f"  {c.chunk_id:<22} {c.retrieved_by():<11} "
                f"{(c.dense_rank or '-')!s:>6} {(c.lexical_rank or '-')!s:>7} "
                f"{c.rrf_score:>9.5f} {(round(c.rerank_score, 2) if c.rerank_score is not None else '-')!s:>8}"
            )
        if t.promoted_by_rerank:
            print(f"  promoted by reranker: {', '.join(t.promoted_by_rerank)}")
        if t.dropped_by_rerank:
            print(f"  dropped by reranker:  {', '.join(t.dropped_by_rerank)}")

    _emit(answer.as_dict(), as_json=args.json)
    return 0


def cmd_evidence(args: argparse.Namespace) -> int:
    """Snapshot the lakehouse into Markdown for the evidence folder."""
    from . import evidence

    written = evidence.write_all()
    print("Wrote evidence snapshots:")
    for name, path in written.items():
        print(f"  {name:<16} {path}")
    return 0


def cmd_demo(args: argparse.Namespace) -> int:
    """Prove the failure paths: schema enforcement, gate halting, FAIL lineage."""
    from . import demos

    settings = get_settings()
    if args.which == "all":
        results = demos.run_all(settings)
    else:
        results = demos.DEMOS[args.which](settings)

    print()
    print(f"{'DEMO':<44} {'CORRECT':<8} DETAIL")
    print("-" * 118)
    for r in results:
        print(f"{r.name:<44} {'yes' if r.passed else 'NO':<8} {r.detail[:64]}")
        for key, value in r.evidence.items():
            print(f"{'':<53}   {key}: {str(value)[:96]}")

    settings.paths.evidence.mkdir(parents=True, exist_ok=True)
    out = settings.paths.evidence / "failure_path_demos.json"
    out.write_text(json.dumps([r.as_dict() for r in results], indent=2, default=str), encoding="utf-8")
    print(f"\nWrote {out}")

    failed = [r.name for r in results if not r.passed]
    if failed:
        print(f"\nERROR: these safeguards did not behave correctly: {failed}", file=sys.stderr)
        return 1
    print("\nAll failure paths behaved correctly.")
    return 0


def cmd_inject_fault(args: argparse.Namespace) -> int:
    """Corrupt the lakehouse on purpose, so a gate failure can be evidenced."""
    from . import demos

    result = demos.inject_duplicate_silver_row()
    print(
        f"Injected a duplicate '{result['doc_id']}' into Silver: "
        f"{result['rows_before']} rows -> {result['rows_after']} rows for "
        f"{result['distinct_doc_ids']} distinct doc_ids (Delta version {result['delta_version']})."
    )
    print("The Silver quality gate will now fail, halting any downstream stage.")
    _emit(result, as_json=args.json)
    return 0


def cmd_lineage_report(args: argparse.Namespace) -> int:
    from .lineage_report import build_report

    report = build_report()
    print(report["text_report"])
    print()
    print(f"Events file: {report['events_file']} ({report['events']} events)")
    print(f"Wrote evidence/lineage_report.txt and evidence/lineage_graph.mmd")
    _emit({k: v for k, v in report.items() if k != "text_report"}, as_json=args.json)
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    from .lakehouse import delta_io
    from .rag.vector_store import collection_stats

    settings = get_settings()
    tables = {
        "bronze.documents": settings.paths.bronze_documents,
        "quarantine.documents": settings.paths.quarantine_documents,
        "silver.documents": settings.paths.silver_documents,
        "silver.document_chunks": settings.paths.silver_chunks,
        **{f"gold.{name}": path for name, path in settings.gold_tables.items()},
    }

    print(f"{'TABLE':<30} {'ROWS':>7} {'VERSION':>8}")
    print("-" * 48)
    status: dict[str, Any] = {}
    for name, path in tables.items():
        if delta_io.table_exists(path):
            rows = delta_io.row_count(path)
            version = delta_io.current_version(path)
            print(f"{name:<30} {rows:>7} {version:>8}")
            status[name] = {"rows": rows, "version": version}
        else:
            print(f"{name:<30} {'-':>7} {'-':>8}")
            status[name] = None

    vectors = collection_stats(settings)
    print()
    print(f"Vector store: {vectors}")
    print(f"BM25 index:   {'present' if settings.paths.bm25_index.exists() else 'absent'}")
    print(f"Lineage:      {settings.lineage.events_file} "
          f"({'present' if settings.lineage.events_file.exists() else 'absent'})")
    _emit({"tables": status, "vectors": vectors}, as_json=args.json)
    return 0


def cmd_history(args: argparse.Namespace) -> int:
    from .lakehouse import delta_io

    settings = get_settings()
    lookup = {
        "bronze": settings.paths.bronze_documents,
        "quarantine": settings.paths.quarantine_documents,
        "silver": settings.paths.silver_documents,
        "chunks": settings.paths.silver_chunks,
        **{name: path for name, path in settings.gold_tables.items()},
    }
    path = lookup.get(args.table)
    if path is None:
        print(f"unknown table {args.table!r}; expected one of {sorted(lookup)}", file=sys.stderr)
        return 1
    if not delta_io.table_exists(path):
        print(f"table {args.table} does not exist yet", file=sys.stderr)
        return 1

    entries = delta_io.history(path, limit=args.limit)
    print(f"Delta transaction log for {args.table} ({len(entries)} entries, newest first)")
    print(f"{'VER':>4}  {'OPERATION':<20} {'TIMESTAMP':<26} METRICS")
    print("-" * 110)
    for entry in entries:
        metrics = entry.get("operationMetrics") or {}
        interesting = {
            k: v for k, v in metrics.items()
            if k in ("num_output_rows", "numOutputRows", "num_target_rows_inserted",
                     "num_target_rows_updated", "num_target_rows_deleted", "numFiles")
        }
        print(
            f"{entry.get('version', '?'):>4}  {str(entry.get('operation', ''))[:20]:<20} "
            f"{str(entry.get('timestamp', ''))[:26]:<26} {interesting}"
        )
    _emit({"table": args.table, "history": entries}, as_json=args.json)
    return 0


def pipeline_steps(args: argparse.Namespace) -> list[tuple[str, Any, argparse.Namespace]]:
    """The ordered stages of a full pipeline run, each with its own arguments.

    Each stage gets a Namespace built for it. Passing the pipeline's own
    Namespace through would mean `produce` reading `args.batch`, which exists
    only on the `produce` subparser, and failing with AttributeError.
    `tests/test_cli.py` checks every stage here against its real subparser.
    """

    def stage_args(**overrides: Any) -> argparse.Namespace:
        return argparse.Namespace(json=args.json, **overrides)

    return [
        # A fresh clone has corpus/ but not the rendered documents under data/,
        # which is git-ignored because it is generated. Rendering first makes
        # `pipeline` work on a clone with no other setup.
        ("build-corpus", cmd_build_corpus, stage_args(no_clean=False)),
        ("produce", cmd_produce, stage_args(batch="initial", no_invalid=False)),
        ("consume", cmd_consume, stage_args()),
        ("gate:bronze", cmd_gate, stage_args(name="bronze")),
        ("silver", cmd_silver, stage_args()),
        ("gate:silver", cmd_gate, stage_args(name="silver")),
        ("chunk", cmd_chunk, stage_args()),
        ("gate:chunks", cmd_gate, stage_args(name="chunks")),
        ("gold", cmd_gold, stage_args()),
        ("gate:gold", cmd_gate, stage_args(name="gold")),
        ("index", cmd_index, stage_args()),
        ("evaluate", cmd_evaluate, stage_args(no_fail=False)),
        ("lineage-report", cmd_lineage_report, stage_args()),
    ]


def cmd_pipeline(args: argparse.Namespace) -> int:
    """Run every stage in order. Airflow does this as a DAG; this is the manual path."""
    from .quality.gate import QualityGateFailed

    for name, func, step in pipeline_steps(args):
        print()
        print("=" * 78)
        print(f"STAGE: {name}")
        print("=" * 78)
        try:
            code = func(step)
        except QualityGateFailed as exc:
            print(f"\nPipeline halted at {name}: {exc}", file=sys.stderr)
            return 1
        except Exception as exc:  # noqa: BLE001 - the CLI is the boundary
            print(f"\nPipeline halted at {name}: {type(exc).__name__}: {exc}", file=sys.stderr)
            return 1
        if code != 0:
            print(f"\nPipeline halted at {name} (exit {code}).", file=sys.stderr)
            return code

    print()
    print("Pipeline completed successfully.")
    return 0


def cmd_reset(args: argparse.Namespace) -> int:
    import shutil

    settings = get_settings()
    targets = [
        settings.paths.lakehouse,
        settings.paths.vectorstore,
        settings.paths.gx_root,
    ]
    if args.all:
        targets.append(settings.paths.lineage)

    for target in targets:
        if target.exists():
            shutil.rmtree(target)
            print(f"removed {target}")
    print("Reset complete. Re-run `produce` (Kafka offsets are unaffected; "
          "use a new consumer group or reset offsets to re-read the topic).")
    return 0


# --------------------------------------------------------------------------- parser
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="suka",
        description="Smart University Knowledge Assistant pipeline",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--json", action="store_true", help="also print the machine-readable result")
    parser.add_argument("--log-level", default=None, help="DEBUG, INFO, WARNING, ERROR")
    parser.add_argument("--log-file", type=Path, default=None, help="also write logs to this file")

    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("build-corpus", help="render the Markdown corpus into PDF/DOCX/MD")
    p.add_argument("--no-clean", action="store_true", help="keep previously rendered files")
    p.set_defaults(func=cmd_build_corpus)

    p = sub.add_parser("produce", help="publish documents to the raw Kafka topic")
    p.add_argument("--batch", choices=["initial", "update"], default="initial")
    p.add_argument("--no-invalid", action="store_true", help="do not inject malformed records")
    p.set_defaults(func=cmd_produce)

    p = sub.add_parser("consume", help="validate the raw topic into Bronze and quarantine")
    p.set_defaults(func=cmd_consume)

    p = sub.add_parser("silver", help="clean and MERGE Bronze into Silver")
    p.set_defaults(func=cmd_silver)

    p = sub.add_parser("chunk", help="split Silver documents into retrievable chunks")
    p.set_defaults(func=cmd_chunk)

    p = sub.add_parser("gold", help="rebuild the Gold aggregate tables")
    p.set_defaults(func=cmd_gold)

    p = sub.add_parser("gate", help="run a Great Expectations quality gate")
    p.add_argument("name", choices=["bronze", "silver", "chunks", "gold"])
    p.set_defaults(func=cmd_gate)

    p = sub.add_parser("index", help="build the Chroma and BM25 indexes")
    p.set_defaults(func=cmd_index)

    p = sub.add_parser("evaluate", help="run the gold-standard question set")
    p.add_argument("--no-fail", action="store_true", help="report but do not fail on low accuracy")
    p.set_defaults(func=cmd_evaluate)

    p = sub.add_parser("ask", help="ask the assistant a question")
    p.add_argument("question")
    p.add_argument("--top-n", type=int, default=None, help="how many chunks to ground the answer in")
    p.add_argument("--explain", action="store_true", help="show the retrieval trace")
    p.set_defaults(func=cmd_ask)

    p = sub.add_parser("evidence", help="write Markdown snapshots of the lakehouse")
    p.set_defaults(func=cmd_evidence)

    p = sub.add_parser(
        "inject-fault",
        help="deliberately corrupt Silver so a gate failure can be demonstrated",
    )
    p.add_argument("kind", nargs="?", default="duplicate-doc-id", choices=["duplicate-doc-id"])
    p.set_defaults(func=cmd_inject_fault)

    p = sub.add_parser("demo", help="prove the failure paths behave correctly")
    p.add_argument(
        "which",
        nargs="?",
        default="all",
        choices=["all", "schema-enforcement", "gate-failure", "lineage-failure"],
    )
    p.set_defaults(func=cmd_demo)

    p = sub.add_parser("lineage-report", help="summarise the emitted OpenLineage events")
    p.set_defaults(func=cmd_lineage_report)

    p = sub.add_parser("status", help="show row counts and Delta versions for every table")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("history", help="show a Delta table's transaction log")
    p.add_argument("table")
    p.add_argument("--limit", type=int, default=20)
    p.set_defaults(func=cmd_history)

    p = sub.add_parser("pipeline", help="run every stage in order")
    p.set_defaults(func=cmd_pipeline)

    p = sub.add_parser("reset", help="delete the lakehouse, vector store and GE state")
    p.add_argument("--all", action="store_true", help="also delete the lineage events file")
    p.set_defaults(func=cmd_reset)

    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)

    # `ask` is the one command whose output a person reads directly, so it
    # stays quiet unless the retrieval trace was requested or a level was set
    # explicitly. Every other command is a pipeline stage whose log *is* the
    # output.
    level = args.log_level
    if level is None and args.command == "ask" and not getattr(args, "explain", False):
        level = "WARNING"

    logging_utils.configure(level, log_file=args.log_file)
    get_settings().paths.ensure()
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
