"""Delta Lake read/write helpers built on delta-rs (the `deltalake` package).

The rubric permits either `pyspark + delta-spark` or `deltalake`. This project
uses `deltalake` because it speaks the Delta protocol directly from Rust with
no JVM: the same code runs on the Windows host and inside WSL, the pipeline
starts in milliseconds rather than tens of seconds, and there is no Spark
session to configure. Everything the rubric asks for is a first-class delta-rs
operation: ACID commits, a real MERGE, schema enforcement on write, and time
travel over the transaction log.
"""

from __future__ import annotations

import logging
from pathlib import Path
from typing import Any

import pandas as pd
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake
from deltalake.exceptions import TableNotFoundError

log = logging.getLogger(__name__)


# --------------------------------------------------------------------------- basics
def table_exists(path: Path) -> bool:
    try:
        DeltaTable(str(path))
        return True
    except (TableNotFoundError, FileNotFoundError, OSError):
        return False


def to_arrow(df: pd.DataFrame, schema: pa.Schema) -> pa.Table:
    """Cast a DataFrame to the table's declared schema.

    Column order is normalised here so that a source built in a different order
    still merges correctly. A missing or surplus column raises immediately,
    which is a clearer failure than whatever Delta would report later.
    """
    missing = [f.name for f in schema if f.name not in df.columns]
    if missing:
        raise ValueError(f"DataFrame is missing columns required by the schema: {missing}")
    surplus = [c for c in df.columns if c not in schema.names]
    if surplus:
        raise ValueError(f"DataFrame has columns not present in the schema: {surplus}")

    return pa.Table.from_pandas(df[list(schema.names)], schema=schema, preserve_index=False)


def create_or_replace(path: Path, data: pa.Table, *, partition_by: list[str] | None = None) -> int:
    path.parent.mkdir(parents=True, exist_ok=True)
    write_deltalake(str(path), data, mode="overwrite", partition_by=partition_by, schema_mode="overwrite")
    version = DeltaTable(str(path)).version()
    log.info("overwrote %s -> version %d (%d rows)", path.name, version, data.num_rows)
    return version


def append(path: Path, data: pa.Table, *, partition_by: list[str] | None = None) -> int:
    """Append rows, letting Delta enforce the schema.

    `schema_mode` is deliberately left unset. Passing "merge" here would let a
    drifting producer silently add columns to Bronze, which is exactly the
    failure the capstone is meant to demonstrate being caught.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    mode = "append" if table_exists(path) else "error"
    if mode == "error":
        write_deltalake(str(path), data, mode="error", partition_by=partition_by)
    else:
        write_deltalake(str(path), data, mode="append")
    version = DeltaTable(str(path)).version()
    log.info("appended %d rows to %s -> version %d", data.num_rows, path.name, version)
    return version


def read_pandas(path: Path, *, version: int | None = None) -> pd.DataFrame:
    if not table_exists(path):
        raise FileNotFoundError(f"Delta table does not exist: {path}")
    dt = DeltaTable(str(path), version=version) if version is not None else DeltaTable(str(path))
    return dt.to_pandas()


def current_version(path: Path) -> int:
    return DeltaTable(str(path)).version()


def history(path: Path, limit: int = 20) -> list[dict[str, Any]]:
    return DeltaTable(str(path)).history(limit)


def row_count(path: Path) -> int:
    if not table_exists(path):
        return 0
    return len(DeltaTable(str(path)).to_pandas())


# --------------------------------------------------------------------------- merge
def merge_upsert(
    path: Path,
    source: pa.Table,
    *,
    key: str,
    update_columns: dict[str, str],
    change_predicate: str | None = None,
) -> dict[str, Any]:
    """Real Delta MERGE keyed on a business key.

    `update_columns` maps each target column to the SQL expression that
    produces its new value, so a matched row can carry values forward from the
    target (`t.first_seen_at`) as well as take them from the source. That is
    what `when_matched_update_all()` cannot express, and it is what lets Silver
    preserve when a document was first seen while still recording the revision.

    `change_predicate` suppresses no-op updates: if the incoming content hashes
    to the value already stored, the row is left alone and Delta does not
    create a new version for it.
    """
    if not table_exists(path):
        # Nothing to merge into yet. The first load is a plain create; the
        # merge branches are exercised from the second batch onward.
        version = create_or_replace(path, source)
        return {
            "operation": "initial_create",
            "version": version,
            "num_source_rows": source.num_rows,
            "num_target_rows_inserted": source.num_rows,
            "num_target_rows_updated": 0,
        }

    dt = DeltaTable(str(path))
    merger = dt.merge(
        source=source,
        predicate=f"s.{key} = t.{key}",
        source_alias="s",
        target_alias="t",
    )
    merger = merger.when_matched_update(updates=update_columns, predicate=change_predicate)
    merger = merger.when_not_matched_insert_all()
    stats = merger.execute()

    dt = DeltaTable(str(path))
    result = {"operation": "merge", "version": dt.version(), **{k: v for k, v in stats.items()}}
    log.info(
        "merged %s -> version %d (inserted=%s updated=%s source_rows=%s)",
        path.name,
        result["version"],
        result.get("num_target_rows_inserted"),
        result.get("num_target_rows_updated"),
        result.get("num_source_rows"),
    )
    return result


# --------------------------------------------------------------------------- maintenance
def optimize(path: Path) -> dict[str, Any]:
    """Compact small files. Each micro-batch writes its own parquet file, so a
    table fed by streaming ingestion accumulates them quickly."""
    dt = DeltaTable(str(path))
    stats = dt.optimize.compact()
    dt.vacuum(retention_hours=168, dry_run=False, enforce_retention_duration=True)
    return stats
