"""Silver to Gold: genuine aggregates.

Every Gold table changes the grain. None of them is one row per document, so
none of them is a copy of Silver with extra columns:

    department_summary   one row per department
    doc_type_summary     one row per document type
    corpus_kpis          one row per metric, over the whole corpus
    ingestion_quality    one row per ingestion batch, joining Bronze acceptance
                         counts to quarantine rejection counts

`ingestion_quality` is the one the operations team actually watches: it is the
only place where the accepted and rejected sides of the ingestion boundary are
brought back together.
"""

from __future__ import annotations

import logging
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from ..config import Settings, get_settings
from ..lineage import LineageEmitter, delta_dataset
from . import delta_io
from .schemas import (
    GOLD_CORPUS_KPIS,
    GOLD_DEPARTMENT_SUMMARY,
    GOLD_DOC_TYPE_SUMMARY,
    GOLD_INGESTION_QUALITY,
    schema_fields,
)

log = logging.getLogger(__name__)


# --------------------------------------------------------------------------- builders
def build_department_summary(
    silver: pd.DataFrame, chunks: pd.DataFrame, computed_at: datetime
) -> pd.DataFrame:
    chunk_counts = chunks.groupby("doc_id").size().rename("chunk_count")
    joined = silver.join(chunk_counts, on="doc_id").fillna({"chunk_count": 0})

    grouped = joined.groupby("department", as_index=False).agg(
        document_count=("doc_id", "nunique"),
        distinct_doc_types=("doc_type", "nunique"),
        total_pages=("page_count", "sum"),
        total_words=("word_count", "sum"),
        avg_words_per_document=("word_count", "mean"),
        avg_pages_per_document=("page_count", "mean"),
        total_chunks=("chunk_count", "sum"),
        earliest_effective_date=("effective_date", "min"),
        latest_effective_date=("effective_date", "max"),
        documents_revised=("revision_count", lambda s: int((s > 1).sum())),
    )

    grouped["document_count"] = grouped["document_count"].astype("int32")
    grouped["distinct_doc_types"] = grouped["distinct_doc_types"].astype("int32")
    grouped["total_pages"] = grouped["total_pages"].astype("int32")
    grouped["total_words"] = grouped["total_words"].astype("int64")
    grouped["total_chunks"] = grouped["total_chunks"].astype("int32")
    grouped["documents_revised"] = grouped["documents_revised"].astype("int32")
    grouped["avg_words_per_document"] = grouped["avg_words_per_document"].round(1)
    grouped["avg_pages_per_document"] = grouped["avg_pages_per_document"].round(2)
    grouped["computed_at"] = computed_at
    return grouped.sort_values("document_count", ascending=False).reset_index(drop=True)


def build_doc_type_summary(
    silver: pd.DataFrame, chunks: pd.DataFrame, computed_at: datetime
) -> pd.DataFrame:
    chunk_counts = chunks.groupby("doc_id").size().rename("chunk_count")
    joined = silver.join(chunk_counts, on="doc_id").fillna({"chunk_count": 0})
    total_pages = int(joined["page_count"].sum()) or 1

    grouped = joined.groupby("doc_type", as_index=False).agg(
        document_count=("doc_id", "nunique"),
        distinct_departments=("department", "nunique"),
        total_pages=("page_count", "sum"),
        avg_words_per_document=("word_count", "mean"),
        avg_chunks_per_document=("chunk_count", "mean"),
    )

    grouped["share_of_corpus_pct"] = (100.0 * grouped["total_pages"] / total_pages).round(2)
    grouped["document_count"] = grouped["document_count"].astype("int32")
    grouped["distinct_departments"] = grouped["distinct_departments"].astype("int32")
    grouped["total_pages"] = grouped["total_pages"].astype("int32")
    grouped["avg_words_per_document"] = grouped["avg_words_per_document"].round(1)
    grouped["avg_chunks_per_document"] = grouped["avg_chunks_per_document"].round(2)
    grouped["computed_at"] = computed_at
    return grouped.sort_values("document_count", ascending=False).reset_index(drop=True)


def build_corpus_kpis(
    silver: pd.DataFrame, chunks: pd.DataFrame, quarantine: pd.DataFrame, computed_at: datetime
) -> pd.DataFrame:
    metrics: list[tuple[str, float, str]] = [
        ("total_documents", float(len(silver)), "documents"),
        ("total_departments", float(silver["department"].nunique()), "departments"),
        ("total_doc_types", float(silver["doc_type"].nunique()), "types"),
        ("total_pages", float(silver["page_count"].sum()), "pages"),
        ("total_words", float(silver["word_count"].sum()), "words"),
        ("total_chunks", float(len(chunks)), "chunks"),
        ("avg_words_per_document", round(float(silver["word_count"].mean()), 1), "words"),
        ("avg_pages_per_document", round(float(silver["page_count"].mean()), 2), "pages"),
        ("avg_chunks_per_document", round(len(chunks) / max(len(silver), 1), 2), "chunks"),
        ("avg_chunk_chars", round(float(chunks["chunk_chars"].mean()), 1), "characters"),
        ("total_reading_minutes", round(float(silver["reading_minutes"].sum()), 1), "minutes"),
        ("documents_revised", float((silver["revision_count"] > 1).sum()), "documents"),
        ("quarantined_records", float(len(quarantine)), "records"),
        (
            "corpus_rejection_rate_pct",
            round(100.0 * len(quarantine) / max(len(quarantine) + len(silver), 1), 2),
            "percent",
        ),
    ]

    df = pd.DataFrame(metrics, columns=["metric", "value", "unit"])
    df["computed_at"] = computed_at
    return df


def build_ingestion_quality(
    bronze: pd.DataFrame, quarantine: pd.DataFrame, computed_at: datetime
) -> pd.DataFrame:
    accepted = bronze.groupby("batch_id").size().rename("accepted_records")
    rejected = quarantine.groupby("batch_id").size().rename("rejected_records")

    reasons = (
        quarantine.groupby("batch_id")["error_fields"].nunique().rename("distinct_rejection_reasons")
        if not quarantine.empty
        else pd.Series(dtype="int64", name="distinct_rejection_reasons")
    )

    def _top_field(batch: str) -> str:
        subset = quarantine[quarantine["batch_id"] == batch]
        if subset.empty:
            return "none"
        exploded = subset["error_fields"].str.split(",").explode().str.strip()
        exploded = exploded[exploded != ""]
        return str(exploded.mode().iloc[0]) if not exploded.empty else "none"

    df = pd.concat([accepted, rejected, reasons], axis=1).fillna(0).reset_index()
    df = df.rename(columns={"index": "batch_id"})
    df["total_records"] = df["accepted_records"] + df["rejected_records"]
    df["rejection_rate_pct"] = (100.0 * df["rejected_records"] / df["total_records"].replace(0, 1)).round(2)
    df["top_rejection_field"] = df["batch_id"].map(_top_field)

    for col in ("accepted_records", "rejected_records", "total_records", "distinct_rejection_reasons"):
        df[col] = df[col].astype("int32")

    df["computed_at"] = computed_at
    return df.sort_values("batch_id").reset_index(drop=True)


# --------------------------------------------------------------------------- stage
def build_gold(
    *,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
) -> dict[str, Any]:
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)
    paths = settings.paths

    inputs = [
        delta_dataset(paths.silver_documents, paths.data_root),
        delta_dataset(paths.silver_chunks, paths.data_root),
        delta_dataset(paths.bronze_documents, paths.data_root),
        delta_dataset(paths.quarantine_documents, paths.data_root),
    ]
    outputs = [delta_dataset(p, paths.data_root) for p in settings.gold_tables.values()]

    with emitter.stage(
        "lakehouse.build_gold",
        description="Aggregate Silver and the quarantine zone into the Gold reporting tables",
        inputs=inputs,
        outputs=outputs,
    ) as run:
        silver = delta_io.read_pandas(paths.silver_documents)
        chunks = delta_io.read_pandas(paths.silver_chunks)
        bronze = delta_io.read_pandas(paths.bronze_documents)
        quarantine = (
            delta_io.read_pandas(paths.quarantine_documents)
            if delta_io.table_exists(paths.quarantine_documents)
            else pd.DataFrame(columns=["batch_id", "error_fields"])
        )

        if silver.empty:
            raise ValueError("Silver is empty; cannot build Gold aggregates")

        computed_at = datetime.now(timezone.utc)

        tables = {
            "department_summary": (
                build_department_summary(silver, chunks, computed_at),
                GOLD_DEPARTMENT_SUMMARY,
                paths.gold_department_summary,
            ),
            "doc_type_summary": (
                build_doc_type_summary(silver, chunks, computed_at),
                GOLD_DOC_TYPE_SUMMARY,
                paths.gold_doc_type_summary,
            ),
            "corpus_kpis": (
                build_corpus_kpis(silver, chunks, quarantine, computed_at),
                GOLD_CORPUS_KPIS,
                paths.gold_corpus_kpis,
            ),
            "ingestion_quality": (
                build_ingestion_quality(bronze, quarantine, computed_at),
                GOLD_INGESTION_QUALITY,
                paths.gold_ingestion_quality,
            ),
        }

        summary: dict[str, Any] = {}
        for name, (df, schema, path) in tables.items():
            arrow = delta_io.to_arrow(df, schema)
            # Aggregates are fully recomputed from Silver every run, so an
            # overwrite is the correct semantics: yesterday's rollup must not
            # survive alongside today's.
            version = delta_io.create_or_replace(path, arrow)
            summary[name] = {"rows": len(df), "delta_version": version}
            run.set_schema(
                delta_dataset(path, paths.data_root)["name"], schema_fields(schema)
            )

        run.record(**{f"{k}_rows": v["rows"] for k, v in summary.items()})

    log.info("gold built: %s", summary)
    return summary
