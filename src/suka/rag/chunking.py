"""Split Silver documents into retrievable chunks.

The chunker is section-aware rather than a fixed character window. University
regulations are written as numbered articles, and an answer to "what is the
minimum attendance requirement" is worth far more when the retrieved chunk is a
whole clause than when it is 900 characters that happen to straddle two.

The strategy is therefore:

  1. split the document at its headings, keeping the heading path
  2. pack consecutive paragraphs of a section into a chunk up to `chunk_size`
  3. split any single oversized paragraph on sentence boundaries
  4. overlap consecutive chunks by `chunk_overlap` characters so a fact that
     falls near a boundary is retrievable from either side

Each chunk keeps its `section_path`, which is what the answer stage cites.
"""

from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone

import pandas as pd

from ..config import Settings, get_settings
from ..lineage import LineageEmitter, delta_dataset
from ..lakehouse import delta_io
from ..lakehouse.schemas import SILVER_CHUNKS, schema_fields

log = logging.getLogger(__name__)

HEADING_RE = re.compile(
    r"^(?:(#{1,4})\s+(.*)|((?:Article|Section|Part|Chapter)\s+\d+[.:]?\s*.*))$",
    re.IGNORECASE,
)
SENTENCE_RE = re.compile(r"(?<=[.!?])\s+(?=[A-Z(])")


@dataclass(frozen=True)
class Chunk:
    doc_id: str
    chunk_index: int
    text: str
    section_path: str

    @property
    def chunk_id(self) -> str:
        return f"{self.doc_id}#{self.chunk_index:04d}"


def _split_sections(text: str) -> list[tuple[str, str]]:
    """Return (section_path, body) pairs, preserving heading nesting."""
    sections: list[tuple[str, str]] = []
    stack: list[str] = []
    current: list[str] = []
    current_path = "Preamble"

    for line in text.split("\n"):
        match = HEADING_RE.match(line.strip())
        if match and line.strip():
            if current:
                sections.append((current_path, "\n".join(current).strip()))
                current = []

            if match.group(1):                      # markdown heading
                level = len(match.group(1))
                title = match.group(2).strip()
            else:                                   # flattened "Article 3: ..." heading
                level = 2
                title = match.group(3).strip()

            stack = stack[: level - 1]
            stack.append(title)
            current_path = " > ".join(stack) or title
        else:
            current.append(line)

    if current:
        sections.append((current_path, "\n".join(current).strip()))

    return [(path, body) for path, body in sections if body]


def _split_long_paragraph(paragraph: str, limit: int) -> list[str]:
    sentences = SENTENCE_RE.split(paragraph)
    out: list[str] = []
    buf = ""
    for sentence in sentences:
        if buf and len(buf) + 1 + len(sentence) > limit:
            out.append(buf)
            buf = sentence
        else:
            buf = f"{buf} {sentence}".strip()
    if buf:
        out.append(buf)

    # A single sentence longer than the limit still has to be cut somewhere.
    final: list[str] = []
    for piece in out:
        while len(piece) > limit:
            final.append(piece[:limit])
            piece = piece[limit:]
        if piece:
            final.append(piece)
    return final


def chunk_document(doc_id: str, content: str, *, chunk_size: int, chunk_overlap: int) -> list[Chunk]:
    chunks: list[Chunk] = []
    index = 0

    for section_path, body in _split_sections(content):
        paragraphs = [p.strip() for p in re.split(r"\n\s*\n", body) if p.strip()]
        buf = ""

        def flush() -> None:
            nonlocal buf, index
            if buf.strip():
                chunks.append(Chunk(doc_id, index, buf.strip(), section_path))
                index += 1
                buf = ""

        for paragraph in paragraphs:
            for piece in (
                _split_long_paragraph(paragraph, chunk_size)
                if len(paragraph) > chunk_size
                else [paragraph]
            ):
                if buf and len(buf) + 2 + len(piece) > chunk_size:
                    tail = buf[-chunk_overlap:] if chunk_overlap else ""
                    flush()
                    # Carry the tail of the previous chunk so a fact split
                    # across the boundary stays retrievable from both sides.
                    buf = f"{tail}\n{piece}".strip() if tail else piece
                else:
                    buf = f"{buf}\n\n{piece}".strip() if buf else piece
        flush()

    return chunks


def build_chunks(
    *,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
) -> dict[str, object]:
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)
    paths = settings.paths

    ds_silver = delta_dataset(paths.silver_documents, paths.data_root)
    ds_chunks = delta_dataset(paths.silver_chunks, paths.data_root)

    with emitter.stage(
        "rag.build_chunks",
        description="Split Silver documents into section-aware, overlapping chunks for retrieval",
        inputs=[ds_silver],
        outputs=[ds_chunks],
    ) as run:
        silver = delta_io.read_pandas(paths.silver_documents)
        if silver.empty:
            raise ValueError("Silver is empty; nothing to chunk")

        chunked_at = datetime.now(timezone.utc)
        rows: list[dict[str, object]] = []

        for doc in silver.itertuples(index=False):
            for chunk in chunk_document(
                doc.doc_id,
                doc.content,
                chunk_size=settings.rag.chunk_size,
                chunk_overlap=settings.rag.chunk_overlap,
            ):
                # Prepend the heading path so the chunk is self-describing.
                # Splitting at headings moves the identifying words out of the
                # body: the chunk under "SWE 321 Software Architecture and
                # Design" reads "Credit hours: 3 | Prerequisites: ...", which
                # contains nothing a search for SWE 321 could match. Carrying
                # the heading into the text fixes retrieval for both legs and
                # makes a quoted chunk meaningful on its own.
                text = f"{chunk.section_path}\n\n{chunk.text}"
                rows.append({
                    "chunk_id": chunk.chunk_id,
                    "doc_id": chunk.doc_id,
                    "chunk_index": chunk.chunk_index,
                    "chunk_text": text,
                    "chunk_chars": len(text),
                    "chunk_words": len(text.split()),
                    "section_path": chunk.section_path,
                    "doc_title": doc.title,
                    "department": doc.department,
                    "doc_type": doc.doc_type,
                    "doc_version": doc.version,
                    "effective_date": doc.effective_date,
                    "source_file": doc.source_file,
                    "chunked_at": chunked_at,
                })

        if not rows:
            raise ValueError("chunking produced no rows")

        df = pd.DataFrame(rows)
        df["chunk_index"] = df["chunk_index"].astype("int32")
        df["chunk_chars"] = df["chunk_chars"].astype("int32")
        df["chunk_words"] = df["chunk_words"].astype("int32")
        df["effective_date"] = pd.to_datetime(df["effective_date"]).dt.date

        arrow = delta_io.to_arrow(df, SILVER_CHUNKS)
        # Chunks are a pure function of Silver, so the table is rebuilt rather
        # than merged. Rebuilding also drops chunks belonging to text that a
        # revision deleted, which an upsert keyed on chunk_id would strand.
        version = delta_io.create_or_replace(paths.silver_chunks, arrow)

        run.set_schema(ds_chunks["name"], schema_fields(SILVER_CHUNKS))
        run.record(documents=len(silver), chunks=len(df), delta_version=version)

    result = {
        "documents": len(silver),
        "chunks": len(df),
        "avg_chunks_per_document": round(len(df) / len(silver), 2),
        "avg_chunk_chars": int(df["chunk_chars"].mean()),
        "delta_version": version,
    }
    log.info("chunking complete: %s", result)
    return result
