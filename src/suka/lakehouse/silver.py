"""Bronze to Silver: clean, deduplicate, and MERGE on the business key.

Silver holds exactly one row per document. It is maintained with a real Delta
MERGE keyed on `doc_id`, so re-ingesting a revised document updates the
existing row rather than appending a second one, and a document the pipeline
has never seen before is inserted.

Two details make the merge more than a formality:

  * `first_seen_at` is carried forward from the target and `revision_count` is
    incremented from the target, so Silver records how long a document has been
    known and how many revisions have passed through. `when_matched_update_all`
    could not express this - it would overwrite both from the source.

  * The matched branch is guarded by `s.content_sha256 <> t.content_sha256`.
    Re-running the pipeline over an unchanged corpus therefore updates nothing
    and creates no new Delta version, which is what makes the stage safely
    re-runnable from Airflow.
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timezone
from typing import Any

import pandas as pd

from ..config import Settings, get_settings
from ..contracts import sha256_text
from ..lineage import LineageEmitter, delta_dataset
from . import delta_io
from .schemas import SILVER_DOCUMENTS, schema_fields

log = logging.getLogger(__name__)

WORDS_PER_MINUTE = 220

# Headings survive PDF extraction as bare lines, so the counter has to match
# both the Markdown form and the flattened form.
SECTION_RE = re.compile(
    r"^(?:#{1,3}\s+\S|(?:Article|Section|Part|Chapter|Clause)\s+\d+)",
    re.IGNORECASE | re.MULTILINE,
)

# The renderer appends a "Document control" trailer to every artefact. It is
# navigational furniture, identical across documents, and actively harmful to
# retrieval: left in, it makes every document look similar to every other.
DOC_CONTROL_RE = re.compile(r"\n#*\s*Document control\b.*\Z", re.IGNORECASE | re.DOTALL)


# --------------------------------------------------------------------------- cleaning
def clean_content(text: str) -> str:
    text = DOC_CONTROL_RE.sub("", text)
    text = text.replace(" ", " ").replace("​", "")
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r" *\n *", "\n", text)

    # PDF extraction repeats a line when a heading straddles a page break.
    lines = text.split("\n")
    deduped: list[str] = []
    for line in lines:
        if deduped and line.strip() and line.strip() == deduped[-1].strip():
            continue
        deduped.append(line)
    text = "\n".join(deduped)

    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def count_sections(text: str) -> int:
    return max(1, len(SECTION_RE.findall(text)))


def _deduplicate(bronze: pd.DataFrame) -> pd.DataFrame:
    """Keep the newest Bronze row per doc_id.

    Bronze is append-only, so a document that has been ingested twice appears
    twice. Ordering by Kafka coordinates rather than by wall-clock time keeps
    the choice deterministic: `ingested_at` is stamped by the producer and can
    tie, whereas the offset within a partition strictly increases.
    """
    ordered = bronze.sort_values(
        ["doc_id", "kafka_timestamp", "kafka_partition", "kafka_offset"],
        ascending=True,
        kind="mergesort",
    )
    return ordered.groupby("doc_id", as_index=False, sort=False).tail(1).reset_index(drop=True)


def transform(bronze: pd.DataFrame, *, processed_at: datetime) -> pd.DataFrame:
    latest = _deduplicate(bronze)

    cleaned = latest["content"].map(clean_content)
    silver = pd.DataFrame({
        "doc_id": latest["doc_id"],
        "version": latest["version"],
        "title": latest["title"].str.strip(),
        "department": latest["department"].str.strip(),
        "author_unit": latest["author_unit"].str.strip(),
        "doc_type": latest["doc_type"],
        "language": latest["language"],
        "effective_date": latest["effective_date"],
        "review_date": latest["review_date"],
        "page_count": latest["page_count"].astype("int32"),
        "source_file": latest["source_file"],
        "source_format": latest["source_format"],
        "content": cleaned,
        # Recomputed over the cleaned text: the Bronze checksum describes what
        # arrived, this one describes what Silver actually stores, and the merge
        # predicate compares against this.
        "content_sha256": cleaned.map(sha256_text),
        "word_count": cleaned.map(lambda t: len(t.split())).astype("int32"),
        "char_count": cleaned.map(len).astype("int32"),
        "section_count": cleaned.map(count_sections).astype("int32"),
        "reading_minutes": cleaned.map(lambda t: round(len(t.split()) / WORDS_PER_MINUTE, 2)),
        "first_seen_at": processed_at,
        "last_updated_at": processed_at,
        "revision_count": 1,
        "source_batch_id": latest["batch_id"],
    })
    silver["revision_count"] = silver["revision_count"].astype("int32")
    return silver


# --------------------------------------------------------------------------- merge spec
MERGE_KEY = "doc_id"

UPDATE_COLUMNS: dict[str, str] = {
    "version": "s.version",
    "title": "s.title",
    "department": "s.department",
    "author_unit": "s.author_unit",
    "doc_type": "s.doc_type",
    "language": "s.language",
    "effective_date": "s.effective_date",
    "review_date": "s.review_date",
    "page_count": "s.page_count",
    "source_file": "s.source_file",
    "source_format": "s.source_format",
    "content": "s.content",
    "content_sha256": "s.content_sha256",
    "word_count": "s.word_count",
    "char_count": "s.char_count",
    "section_count": "s.section_count",
    "reading_minutes": "s.reading_minutes",
    # carried forward from the target, not taken from the source
    "first_seen_at": "t.first_seen_at",
    "revision_count": "t.revision_count + 1",
    # taken from the source
    "last_updated_at": "s.last_updated_at",
    "source_batch_id": "s.source_batch_id",
}

CHANGE_PREDICATE = "s.content_sha256 <> t.content_sha256"


# --------------------------------------------------------------------------- stage
def build_silver(
    *,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
) -> dict[str, Any]:
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)
    paths = settings.paths

    ds_bronze = delta_dataset(paths.bronze_documents, paths.data_root)
    ds_silver = delta_dataset(paths.silver_documents, paths.data_root)

    with emitter.stage(
        "lakehouse.build_silver",
        description="Clean and deduplicate Bronze documents, then MERGE them into Silver on doc_id",
        inputs=[ds_bronze],
        outputs=[ds_silver],
    ) as run:
        bronze = delta_io.read_pandas(paths.bronze_documents)
        if bronze.empty:
            raise ValueError("Bronze is empty; nothing to promote to Silver")

        processed_at = datetime.now(timezone.utc)
        silver_df = transform(bronze, processed_at=processed_at)
        arrow = delta_io.to_arrow(silver_df, SILVER_DOCUMENTS)

        stats = delta_io.merge_upsert(
            paths.silver_documents,
            arrow,
            key=MERGE_KEY,
            update_columns=UPDATE_COLUMNS,
            change_predicate=CHANGE_PREDICATE,
        )

        run.set_schema(ds_silver["name"], schema_fields(SILVER_DOCUMENTS))
        run.record(
            bronze_rows=len(bronze),
            silver_candidates=len(silver_df),
            **{k: v for k, v in stats.items() if isinstance(v, (int, str))},
        )

    result = {
        "bronze_rows": len(bronze),
        "deduplicated_to": len(silver_df),
        "silver_rows": delta_io.row_count(paths.silver_documents),
        **stats,
    }
    log.info("silver built: %s", result)
    return result
