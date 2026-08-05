"""Explicit Arrow schemas for every Delta table.

Declaring the schema up front is what makes Delta's schema enforcement real.
If tables were created by inferring types from whatever DataFrame happened to
be written first, a column that arrived as an integer on Monday and a string on
Tuesday would either be silently widened or would fail for accidental reasons.
With a declared schema, a write whose types do not match is refused by the
Delta protocol itself, which is the behaviour the capstone has to demonstrate.

`docs/ARCHITECTURE.md` explains how each layer's schema relates to the one
above it.
"""

from __future__ import annotations

import pyarrow as pa

TS = pa.timestamp("us", tz="UTC")


# --------------------------------------------------------------------------- bronze
# Exactly what arrived, plus the Kafka coordinates that prove where it came
# from. No cleaning is applied at this layer: Bronze is the audit record.
BRONZE_DOCUMENTS = pa.schema([
    pa.field("doc_id", pa.string(), nullable=False),
    pa.field("version", pa.string(), nullable=False),
    pa.field("title", pa.string(), nullable=False),
    pa.field("department", pa.string(), nullable=False),
    pa.field("author_unit", pa.string(), nullable=False),
    pa.field("doc_type", pa.string(), nullable=False),
    pa.field("language", pa.string(), nullable=False),
    pa.field("effective_date", pa.date32(), nullable=False),
    pa.field("review_date", pa.date32(), nullable=True),
    pa.field("page_count", pa.int32(), nullable=False),
    pa.field("source_file", pa.string(), nullable=False),
    pa.field("source_format", pa.string(), nullable=False),
    pa.field("content", pa.string(), nullable=False),
    pa.field("content_sha256", pa.string(), nullable=False),
    pa.field("ingested_at", TS, nullable=False),
    # provenance
    pa.field("batch_id", pa.string(), nullable=False),
    pa.field("kafka_topic", pa.string(), nullable=False),
    pa.field("kafka_partition", pa.int32(), nullable=False),
    pa.field("kafka_offset", pa.int64(), nullable=False),
    pa.field("kafka_timestamp", TS, nullable=False),
    pa.field("bronze_loaded_at", TS, nullable=False),
])


# --------------------------------------------------------------------------- quarantine
# Every rejected message, the reason it was rejected, and the payload itself so
# the producing team can reproduce the failure.
QUARANTINE_DOCUMENTS = pa.schema([
    pa.field("quarantine_id", pa.string(), nullable=False),
    pa.field("rejected_at", TS, nullable=False),
    pa.field("batch_id", pa.string(), nullable=False),
    pa.field("kafka_topic", pa.string(), nullable=False),
    pa.field("kafka_partition", pa.int32(), nullable=False),
    pa.field("kafka_offset", pa.int64(), nullable=False),
    pa.field("kafka_key", pa.string(), nullable=True),
    pa.field("rejection_stage", pa.string(), nullable=False),
    pa.field("rejection_reason", pa.string(), nullable=False),
    pa.field("error_count", pa.int32(), nullable=False),
    pa.field("error_fields", pa.string(), nullable=False),
    pa.field("error_details", pa.string(), nullable=False),
    pa.field("raw_payload", pa.string(), nullable=False),
    pa.field("payload_sha256", pa.string(), nullable=False),
    # The corruption the producer deliberately introduced, read off the Kafka
    # header. Present only for injected test traffic; null for real failures.
    pa.field("injected_corruption", pa.string(), nullable=True),
])


# --------------------------------------------------------------------------- silver
# One row per document, keyed on doc_id, maintained by MERGE. `first_seen_at`
# and `revision_count` are carried forward by the merge rather than overwritten,
# so the table records the document's history at this grain.
SILVER_DOCUMENTS = pa.schema([
    pa.field("doc_id", pa.string(), nullable=False),
    pa.field("version", pa.string(), nullable=False),
    pa.field("title", pa.string(), nullable=False),
    pa.field("department", pa.string(), nullable=False),
    pa.field("author_unit", pa.string(), nullable=False),
    pa.field("doc_type", pa.string(), nullable=False),
    pa.field("language", pa.string(), nullable=False),
    pa.field("effective_date", pa.date32(), nullable=False),
    pa.field("review_date", pa.date32(), nullable=True),
    pa.field("page_count", pa.int32(), nullable=False),
    pa.field("source_file", pa.string(), nullable=False),
    pa.field("source_format", pa.string(), nullable=False),
    pa.field("content", pa.string(), nullable=False),
    pa.field("content_sha256", pa.string(), nullable=False),
    # derived during cleaning
    pa.field("word_count", pa.int32(), nullable=False),
    pa.field("char_count", pa.int32(), nullable=False),
    pa.field("section_count", pa.int32(), nullable=False),
    pa.field("reading_minutes", pa.float64(), nullable=False),
    # merge-maintained history
    pa.field("first_seen_at", TS, nullable=False),
    pa.field("last_updated_at", TS, nullable=False),
    pa.field("revision_count", pa.int32(), nullable=False),
    pa.field("source_batch_id", pa.string(), nullable=False),
])


SILVER_CHUNKS = pa.schema([
    pa.field("chunk_id", pa.string(), nullable=False),
    pa.field("doc_id", pa.string(), nullable=False),
    pa.field("chunk_index", pa.int32(), nullable=False),
    pa.field("chunk_text", pa.string(), nullable=False),
    pa.field("chunk_chars", pa.int32(), nullable=False),
    pa.field("chunk_words", pa.int32(), nullable=False),
    pa.field("section_path", pa.string(), nullable=False),
    # denormalised so a retrieved chunk can be cited without a join
    pa.field("doc_title", pa.string(), nullable=False),
    pa.field("department", pa.string(), nullable=False),
    pa.field("doc_type", pa.string(), nullable=False),
    pa.field("doc_version", pa.string(), nullable=False),
    pa.field("effective_date", pa.date32(), nullable=False),
    pa.field("source_file", pa.string(), nullable=False),
    pa.field("chunked_at", TS, nullable=False),
])


# --------------------------------------------------------------------------- gold
# Genuine aggregates. Every Gold table changes the grain: none of them is one
# row per document.
GOLD_DEPARTMENT_SUMMARY = pa.schema([
    pa.field("department", pa.string(), nullable=False),
    pa.field("document_count", pa.int32(), nullable=False),
    pa.field("distinct_doc_types", pa.int32(), nullable=False),
    pa.field("total_pages", pa.int32(), nullable=False),
    pa.field("total_words", pa.int64(), nullable=False),
    pa.field("avg_words_per_document", pa.float64(), nullable=False),
    pa.field("avg_pages_per_document", pa.float64(), nullable=False),
    pa.field("total_chunks", pa.int32(), nullable=False),
    pa.field("earliest_effective_date", pa.date32(), nullable=False),
    pa.field("latest_effective_date", pa.date32(), nullable=False),
    pa.field("documents_revised", pa.int32(), nullable=False),
    pa.field("computed_at", TS, nullable=False),
])


GOLD_DOC_TYPE_SUMMARY = pa.schema([
    pa.field("doc_type", pa.string(), nullable=False),
    pa.field("document_count", pa.int32(), nullable=False),
    pa.field("distinct_departments", pa.int32(), nullable=False),
    pa.field("total_pages", pa.int32(), nullable=False),
    pa.field("avg_words_per_document", pa.float64(), nullable=False),
    pa.field("avg_chunks_per_document", pa.float64(), nullable=False),
    pa.field("share_of_corpus_pct", pa.float64(), nullable=False),
    pa.field("computed_at", TS, nullable=False),
])


GOLD_CORPUS_KPIS = pa.schema([
    pa.field("metric", pa.string(), nullable=False),
    pa.field("value", pa.float64(), nullable=False),
    pa.field("unit", pa.string(), nullable=False),
    pa.field("computed_at", TS, nullable=False),
])


GOLD_INGESTION_QUALITY = pa.schema([
    pa.field("batch_id", pa.string(), nullable=False),
    pa.field("accepted_records", pa.int32(), nullable=False),
    pa.field("rejected_records", pa.int32(), nullable=False),
    pa.field("total_records", pa.int32(), nullable=False),
    pa.field("rejection_rate_pct", pa.float64(), nullable=False),
    pa.field("distinct_rejection_reasons", pa.int32(), nullable=False),
    pa.field("top_rejection_field", pa.string(), nullable=False),
    pa.field("computed_at", TS, nullable=False),
])


ALL_SCHEMAS = {
    "bronze.documents": BRONZE_DOCUMENTS,
    "quarantine.documents": QUARANTINE_DOCUMENTS,
    "silver.documents": SILVER_DOCUMENTS,
    "silver.document_chunks": SILVER_CHUNKS,
    "gold.department_summary": GOLD_DEPARTMENT_SUMMARY,
    "gold.doc_type_summary": GOLD_DOC_TYPE_SUMMARY,
    "gold.corpus_kpis": GOLD_CORPUS_KPIS,
    "gold.ingestion_quality": GOLD_INGESTION_QUALITY,
}


def schema_fields(schema: pa.Schema) -> list[tuple[str, str]]:
    """(name, type) pairs for the OpenLineage schema facet."""
    return [(field.name, str(field.type)) for field in schema]
