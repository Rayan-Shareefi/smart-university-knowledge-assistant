"""Great Expectations suites, one per gated table.

Each suite is written against the guarantee the *previous* stage is supposed to
provide, not against whatever the data happens to look like. The Silver suite
is the clearest example: `expect_column_values_to_be_unique(doc_id)` is the
assertion that the MERGE actually upserted rather than appended. If the merge
predicate were wrong and Silver grew a second row for a revised document, that
expectation is what would catch it, and it would halt the pipeline before the
duplicate reached the vector store and started returning two copies of every
answer.
"""

from __future__ import annotations

import great_expectations as gx
import great_expectations.expectations as gxe

from ..contracts import DOC_ID_PATTERN, SHA256_PATTERN, VERSION_PATTERN, DocumentType

DOC_TYPES = [t.value for t in DocumentType]
LANGUAGES = ["en", "ar"]
SOURCE_FORMATS = ["pdf", "docx", "md"]


def bronze_suite() -> gx.ExpectationSuite:
    """Everything the ingestion contract promised should hold on arrival."""
    suite = gx.ExpectationSuite(name="suka_bronze_documents")
    for expectation in [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="doc_id"),
        gxe.ExpectColumnValuesToMatchRegex(column="doc_id", regex=DOC_ID_PATTERN),
        gxe.ExpectColumnValuesToMatchRegex(column="version", regex=VERSION_PATTERN),
        gxe.ExpectColumnValuesToMatchRegex(column="content_sha256", regex=SHA256_PATTERN),
        gxe.ExpectColumnValuesToNotBeNull(column="content"),
        gxe.ExpectColumnValuesToBeBetween(column="page_count", min_value=1, max_value=2000),
        gxe.ExpectColumnValuesToBeInSet(column="doc_type", value_set=DOC_TYPES),
        gxe.ExpectColumnValuesToBeInSet(column="language", value_set=LANGUAGES),
        gxe.ExpectColumnValuesToBeInSet(column="source_format", value_set=SOURCE_FORMATS),
        gxe.ExpectColumnValuesToNotBeNull(column="kafka_offset"),
        gxe.ExpectColumnValuesToNotBeNull(column="batch_id"),
    ]:
        suite.add_expectation(expectation)
    return suite


def silver_suite() -> gx.ExpectationSuite:
    """One row per document, cleaned, with usable derived fields."""
    suite = gx.ExpectationSuite(name="suka_silver_documents")
    for expectation in [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="doc_id"),
        # The assertion that the MERGE upserted instead of appending.
        gxe.ExpectColumnValuesToBeUnique(column="doc_id"),
        gxe.ExpectColumnValuesToMatchRegex(column="doc_id", regex=DOC_ID_PATTERN),
        gxe.ExpectColumnValuesToNotBeNull(column="content"),
        gxe.ExpectColumnValuesToBeBetween(column="word_count", min_value=50, max_value=100_000),
        gxe.ExpectColumnValuesToBeBetween(column="char_count", min_value=200),
        gxe.ExpectColumnValuesToBeBetween(column="section_count", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="revision_count", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="page_count", min_value=1, max_value=2000),
        gxe.ExpectColumnValuesToBeInSet(column="doc_type", value_set=DOC_TYPES),
        gxe.ExpectColumnValuesToNotBeNull(column="effective_date"),
        gxe.ExpectColumnValuesToMatchRegex(column="content_sha256", regex=SHA256_PATTERN),
    ]:
        suite.add_expectation(expectation)
    return suite


def chunks_suite(max_chunk_chars: int) -> gx.ExpectationSuite:
    """Chunks must be unique, non-empty, and within the configured size."""
    suite = gx.ExpectationSuite(name="suka_silver_chunks")
    for expectation in [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="chunk_id"),
        gxe.ExpectColumnValuesToBeUnique(column="chunk_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="doc_id"),
        gxe.ExpectColumnValuesToNotBeNull(column="chunk_text"),
        # An empty chunk would embed to a meaningless vector and pollute
        # retrieval; a wildly oversized one means the splitter failed open.
        gxe.ExpectColumnValuesToBeBetween(column="chunk_chars", min_value=1, max_value=max_chunk_chars),
        gxe.ExpectColumnValuesToBeBetween(column="chunk_words", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="chunk_index", min_value=0),
        gxe.ExpectColumnValuesToNotBeNull(column="section_path"),
        gxe.ExpectColumnValuesToNotBeNull(column="doc_title"),
    ]:
        suite.add_expectation(expectation)
    return suite


def gold_department_suite() -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name="suka_gold_department_summary")
    for expectation in [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="department"),
        gxe.ExpectColumnValuesToBeUnique(column="department"),
        gxe.ExpectColumnValuesToBeBetween(column="document_count", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="total_pages", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="total_chunks", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="avg_words_per_document", min_value=1),
    ]:
        suite.add_expectation(expectation)
    return suite


def gold_doc_type_suite() -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name="suka_gold_doc_type_summary")
    for expectation in [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="doc_type"),
        gxe.ExpectColumnValuesToBeUnique(column="doc_type"),
        gxe.ExpectColumnValuesToBeInSet(column="doc_type", value_set=DOC_TYPES),
        gxe.ExpectColumnValuesToBeBetween(column="document_count", min_value=1),
        gxe.ExpectColumnValuesToBeBetween(column="total_pages", min_value=1),
        # Every row is a share of the same corpus, so no single type can
        # account for more than all of it. A value above 100 means the
        # denominator drifted away from the numerator.
        gxe.ExpectColumnValuesToBeBetween(column="share_of_corpus_pct", min_value=0, max_value=100),
        gxe.ExpectColumnValuesToBeBetween(column="avg_chunks_per_document", min_value=0),
    ]:
        suite.add_expectation(expectation)
    return suite


def gold_corpus_kpis_suite() -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name="suka_gold_corpus_kpis")
    for expectation in [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="metric"),
        gxe.ExpectColumnValuesToBeUnique(column="metric"),
        gxe.ExpectColumnValuesToNotBeNull(column="unit"),
        # KPIs here are counts, averages and percentages; none of them can be
        # negative, and a negative would mean an aggregate was computed over an
        # empty or mis-joined frame.
        gxe.ExpectColumnValuesToBeBetween(column="value", min_value=0),
    ]:
        suite.add_expectation(expectation)
    return suite


def gold_ingestion_quality_suite() -> gx.ExpectationSuite:
    suite = gx.ExpectationSuite(name="suka_gold_ingestion_quality")
    for expectation in [
        gxe.ExpectTableRowCountToBeBetween(min_value=1),
        gxe.ExpectColumnValuesToNotBeNull(column="batch_id"),
        gxe.ExpectColumnValuesToBeUnique(column="batch_id"),
        gxe.ExpectColumnValuesToBeBetween(column="rejection_rate_pct", min_value=0, max_value=100),
        gxe.ExpectColumnValuesToBeBetween(column="total_records", min_value=1),
        # A batch where nothing was accepted means the contract and the
        # producer have diverged; the pipeline should stop rather than build
        # an empty corpus on top of it.
        gxe.ExpectColumnValuesToBeBetween(column="accepted_records", min_value=1),
    ]:
        suite.add_expectation(expectation)
    return suite
