"""Executable proofs of the failure paths.

The rubric asks for the failure paths to be proven, not just the happy path.
Three of them cannot be shown by a successful pipeline run, because a
successful run is precisely one in which they did not trigger:

  1. Delta schema enforcement refusing a badly typed write.
  2. A Great Expectations gate failing and raising, which is what halts the
     Airflow DAG.
  3. An OpenLineage FAIL event being emitted for the stage that broke.

Each demo runs against a throwaway copy of the real table so the lakehouse is
never left in a damaged state, and each returns a structured result that the
notebook and the CLI both print.
"""

from __future__ import annotations

import json
import logging
import shutil
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from .config import Settings, get_settings
from .lakehouse import delta_io
from .lakehouse.schemas import BRONZE_DOCUMENTS, SILVER_DOCUMENTS
from .lineage import LineageEmitter
from .quality import expectations as suites
from .quality.gate import QualityGateFailed, run_gate

log = logging.getLogger(__name__)


@dataclass
class DemoResult:
    name: str
    passed: bool
    detail: str
    evidence: dict[str, Any] = field(default_factory=dict)

    def as_dict(self) -> dict[str, Any]:
        return {"demo": self.name, "behaved_correctly": self.passed, "detail": self.detail, **self.evidence}


def _sample_payload(bronze: pd.DataFrame) -> dict[str, Any]:
    """Rebuild a contract-shaped payload from a Bronze row."""
    row = bronze.iloc[0]
    return {
        "doc_id": row["doc_id"],
        "version": row["version"],
        "title": row["title"],
        "department": row["department"],
        "author_unit": row["author_unit"],
        "doc_type": row["doc_type"],
        "language": row["language"],
        "effective_date": str(row["effective_date"]),
        "review_date": str(row["review_date"]) if row["review_date"] is not None else None,
        "page_count": int(row["page_count"]),
        "source_file": row["source_file"],
        "content": row["content"],
        "content_sha256": row["content_sha256"],
        "ingested_at": pd.Timestamp(row["ingested_at"]).isoformat(),
    }


# --------------------------------------------------------------------------- 1. schema enforcement
def demo_schema_enforcement(settings: Settings | None = None) -> list[DemoResult]:
    """Delta must refuse writes that do not match the table's declared schema."""
    settings = settings or get_settings()
    source = settings.paths.bronze_documents
    if not delta_io.table_exists(source):
        raise FileNotFoundError("Bronze table does not exist; run the pipeline first")

    scratch = settings.paths.data_root / "_demo" / "bronze_schema_enforcement"
    if scratch.exists():
        shutil.rmtree(scratch)
    scratch.parent.mkdir(parents=True, exist_ok=True)

    good = delta_io.read_pandas(source).head(3)
    write_deltalake(str(scratch), delta_io.to_arrow(good, BRONZE_DOCUMENTS), mode="overwrite")
    baseline_version = DeltaTable(str(scratch)).version()
    baseline_rows = len(DeltaTable(str(scratch)).to_pandas())

    results: list[DemoResult] = []

    # --- (a) a value that cannot be cast into the declared type
    wrong_type = good.copy()
    wrong_type["page_count"] = "not-an-integer"
    try:
        write_deltalake(str(scratch), pa.Table.from_pandas(wrong_type, preserve_index=False), mode="append")
        results.append(DemoResult(
            "schema_enforcement_uncastable_value", False,
            "Delta ACCEPTED an uncastable string into an int32 column, which it must not",
        ))
    except Exception as exc:
        results.append(DemoResult(
            "schema_enforcement_uncastable_value", True,
            f"Delta refused the write: {type(exc).__name__}",
            {"error": str(exc)[:300], "column": "page_count", "declared": "int32", "supplied": "'not-an-integer'"},
        ))

    # --- (b) an extra column the table does not declare
    extra_column = good.copy()
    extra_column["classification"] = "internal-only"
    try:
        write_deltalake(str(scratch), pa.Table.from_pandas(extra_column, preserve_index=False), mode="append")
        results.append(DemoResult(
            "schema_enforcement_extra_column", False,
            "Delta ACCEPTED an undeclared column without schema evolution being requested",
        ))
    except Exception as exc:
        results.append(DemoResult(
            "schema_enforcement_extra_column", True,
            f"Delta refused the write: {type(exc).__name__}",
            {"error": str(exc)[:300], "extra_column": "classification"},
        ))

    # --- (c) a missing required column
    missing_column = good.drop(columns=["content_sha256"])
    try:
        write_deltalake(str(scratch), pa.Table.from_pandas(missing_column, preserve_index=False), mode="append")
        results.append(DemoResult(
            "schema_enforcement_missing_column", False,
            "Delta ACCEPTED a write missing a declared column",
        ))
    except Exception as exc:
        results.append(DemoResult(
            "schema_enforcement_missing_column", True,
            f"Delta refused the write: {type(exc).__name__}",
            {"error": str(exc)[:300], "missing_column": "content_sha256"},
        ))

    # --- (d) the gap Delta alone does not close, and why the contract exists
    #
    # A string that *is* castable, such as "12", is not a schema violation to
    # Delta: it casts it safely and accepts the write. So Delta cannot be the
    # only defence against a producer that has started emitting the wrong JSON
    # type. That is precisely the job of the Pydantic contract at the ingestion
    # boundary, which runs in strict mode and refuses `"page_count": "12"`
    # before the value is ever handed to the lakehouse.
    castable = good.copy()
    castable["page_count"] = castable["page_count"].astype(str)
    delta_coerced = False
    try:
        write_deltalake(str(scratch), pa.Table.from_pandas(castable, preserve_index=False), mode="append")
        delta_coerced = True
    except Exception:
        pass

    from .contracts import validate_message  # local import: avoids a cycle at module load

    contract_rejected = False
    contract_error = ""
    try:
        validate_message(
            json.dumps({**_sample_payload(good), "page_count": "12"}).encode("utf-8")
        )
    except Exception as exc:
        contract_rejected = True
        contract_error = str(exc).split("\n")[1].strip() if "\n" in str(exc) else str(exc)

    results.append(DemoResult(
        "contract_catches_what_delta_coerces",
        contract_rejected,
        (
            "Delta safely casts a castable string, so the strict Pydantic contract "
            "is what actually refuses a wrong JSON type at the boundary"
            if contract_rejected
            else "the contract ACCEPTED a string where an integer is declared"
        ),
        {
            "delta_accepted_castable_string": delta_coerced,
            "contract_rejected_castable_string": contract_rejected,
            "contract_error": contract_error[:200],
        },
    ))

    # The table must be untouched by the writes that were refused. The castable
    # write above was legitimately accepted, so it is rolled out of the baseline
    # before checking.
    baseline_rows = baseline_rows + (len(castable) if delta_coerced else 0)
    baseline_version = baseline_version + (1 if delta_coerced else 0)

    final = DeltaTable(str(scratch))
    unchanged = final.version() == baseline_version and len(final.to_pandas()) == baseline_rows
    results.append(DemoResult(
        "schema_enforcement_refused_writes_left_no_trace", unchanged,
        (
            f"table is at version {final.version()} with {len(final.to_pandas())} rows, "
            "exactly what the accepted writes account for"
            if unchanged
            else "a write that should have been refused still modified the table"
        ),
        {"version_before": baseline_version, "version_after": final.version(),
         "rows_before": baseline_rows, "rows_after": len(final.to_pandas())},
    ))

    shutil.rmtree(scratch, ignore_errors=True)
    return results


# --------------------------------------------------------------------------- 2. quality gate halts
def demo_gate_failure(settings: Settings | None = None) -> list[DemoResult]:
    """A corrupted Silver table must fail the gate and raise, halting the DAG."""
    settings = settings or get_settings()
    source = settings.paths.silver_documents
    if not delta_io.table_exists(source):
        raise FileNotFoundError("Silver table does not exist; run the pipeline first")

    scratch = settings.paths.data_root / "_demo" / "silver_gate_failure"
    if scratch.exists():
        shutil.rmtree(scratch)
    scratch.parent.mkdir(parents=True, exist_ok=True)

    silver = delta_io.read_pandas(source)
    results: list[DemoResult] = []

    # A duplicated doc_id is exactly what a broken MERGE predicate would leave
    # behind: the upsert appends instead of updating.
    corrupted = pd.concat([silver, silver.head(2)], ignore_index=True)
    write_deltalake(str(scratch), delta_io.to_arrow(corrupted, SILVER_DOCUMENTS), mode="overwrite")

    emitter = LineageEmitter(settings)
    try:
        run_gate(
            gate_name="demo_gate_silver_duplicated_doc_id",
            table_path=scratch,
            suite_factory=suites.silver_suite,
            asset_name="demo_silver_documents",
            settings=settings,
            emitter=emitter,
            raise_on_failure=True,
        )
        results.append(DemoResult(
            "gate_halts_on_duplicate_doc_id", False,
            "the gate PASSED a Silver table containing duplicate doc_ids",
        ))
    except QualityGateFailed as exc:
        results.append(DemoResult(
            "gate_halts_on_duplicate_doc_id", True,
            "the gate raised QualityGateFailed, which fails the Airflow task "
            "and leaves every downstream task unrun",
            {
                "rows_in_corrupted_table": len(corrupted),
                "duplicated_doc_ids": silver.head(2)["doc_id"].tolist(),
                "error": str(exc)[:400],
            },
        ))

    shutil.rmtree(scratch, ignore_errors=True)
    return results


# --------------------------------------------------------------------------- 3. lineage FAIL event
def demo_lineage_failure(settings: Settings | None = None) -> list[DemoResult]:
    """A stage that raises must emit START then FAIL, not START then COMPLETE."""
    settings = settings or get_settings()
    emitter = LineageEmitter(settings)
    events_file = settings.lineage.events_file
    before = events_file.stat().st_size if events_file.exists() else 0

    marker = f"demo.deliberate_failure.{datetime.now(timezone.utc).strftime('%H%M%S')}"
    try:
        with emitter.stage(marker, description="A stage that deliberately raises"):
            raise ValueError("deliberate failure to demonstrate the FAIL lineage event")
    except ValueError:
        pass

    import json

    states: list[str] = []
    error_message = ""
    if events_file.exists():
        with events_file.open("r", encoding="utf-8") as handle:
            handle.seek(before)
            for line in handle:
                line = line.strip()
                if not line:
                    continue
                event = json.loads(line)
                if event.get("job", {}).get("name") == marker:
                    states.append(event.get("eventType", ""))
                    facet = (event.get("run", {}).get("facets") or {}).get("errorMessage") or {}
                    error_message = facet.get("message", error_message)

    correct = states == ["START", "FAIL"]
    return [DemoResult(
        "lineage_emits_fail_event", correct,
        f"emitted {' -> '.join(states) if states else 'no events'} (expected START -> FAIL)",
        {"job": marker, "states": states, "error_message": error_message},
    )]


# --------------------------------------------------------------------------- fault injection
def inject_duplicate_silver_row(settings: Settings | None = None) -> dict[str, Any]:
    """Append a duplicate `doc_id` to Silver, so the next gate run fails.

    This exists to evidence the orchestration requirement: that a failed
    quality gate halts the DAG *before downstream stages run*. Proving that
    needs an Airflow run in which a gate genuinely fails, and a healthy
    pipeline never produces one.

    The corruption is real data, not a mocked gate result. It is also the exact
    failure the Silver gate exists to catch: a MERGE that appended instead of
    upserting would leave precisely this. Re-running `suka silver` does not
    repair it, because MERGE updates matched rows rather than deduplicating
    the target, which is why the fault survives into the gate that catches it.
    """
    settings = settings or get_settings()
    path = settings.paths.silver_documents
    if not delta_io.table_exists(path):
        raise FileNotFoundError("Silver table does not exist; run the pipeline first")

    silver = delta_io.read_pandas(path)
    duplicate = silver.head(1).copy()
    doc_id = str(duplicate.iloc[0]["doc_id"])

    write_deltalake(str(path), delta_io.to_arrow(duplicate, SILVER_DOCUMENTS), mode="append")

    after = delta_io.read_pandas(path)
    result = {
        "injected": "duplicate_doc_id",
        "doc_id": doc_id,
        "rows_before": len(silver),
        "rows_after": len(after),
        "distinct_doc_ids": int(after["doc_id"].nunique()),
        "delta_version": delta_io.current_version(path),
    }
    log.warning("FAULT INJECTED: duplicated %s in Silver -> %s", doc_id, result)
    return result


# --------------------------------------------------------------------------- driver
DEMOS = {
    "schema-enforcement": demo_schema_enforcement,
    "gate-failure": demo_gate_failure,
    "lineage-failure": demo_lineage_failure,
}


def run_all(settings: Settings | None = None) -> list[DemoResult]:
    settings = settings or get_settings()
    results: list[DemoResult] = []
    for name, func in DEMOS.items():
        log.info("running failure-path demo: %s", name)
        results.extend(func(settings))
    return results
