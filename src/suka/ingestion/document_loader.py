"""Read documents off disk and turn them into contract payloads.

Three formats, three genuinely different extraction paths:

    .pdf   pypdf walks the page tree; `page_count` is the real page count
    .docx  python-docx walks paragraphs and tables; pages are estimated
    .md    read directly; pages are estimated

Everything the contract needs that is not recoverable from the file body
(department, doc_type, effective_date) is carried in a sidecar manifest written
by the corpus renderer. The document code and version, however, are parsed back
out of the rendered text, because that is what an ingestion pipeline actually
has to do with documents that arrive from the outside world.
"""

from __future__ import annotations

import json
import logging
import re
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator

from ..contracts import sha256_text

log = logging.getLogger(__name__)

# ~2,600 characters of body text per page is what the PDF renderer produces at
# A4 with 10pt type; used to estimate pages for formats that have no page model.
CHARS_PER_PAGE = 2600

DOC_CODE_RE = re.compile(r"Document code:\s*([A-Z]{2,4}-[A-Z]{2,6}-\d{3})")
VERSION_RE = re.compile(r"Version:\s*(v\d+\.\d+)")


@dataclass(frozen=True)
class LoadedDocument:
    path: Path
    fmt: str
    doc_id: str
    version: str
    content: str
    page_count: int

    @property
    def content_sha256(self) -> str:
        return sha256_text(self.content)


# --------------------------------------------------------------------------- extractors
def _extract_pdf(path: Path) -> tuple[str, int]:
    """Extract PDF text while recovering its heading structure.

    `extract_text()` returns a flat wall of text in which a heading is
    indistinguishable from a sentence. Everything downstream then degrades:
    the chunker cannot split on sections, so it falls back to blind character
    windows that cut mid-sentence, and a chunk loses the heading that says
    what it is about.

    A PDF does carry the information, just not in the text stream. pypdf's
    visitor exposes the font and size of every fragment, so the body size can
    be taken as the most common one and anything set larger and bold treated
    as a heading. Headings are re-emitted as Markdown so that PDF, DOCX and
    Markdown all reach the chunker in one structural form.
    """
    from pypdf import PdfReader

    reader = PdfReader(str(path))
    pages: list[list[tuple[float, str, float, bool]]] = []

    for page in reader.pages:
        fragments: list[tuple[float, str, float, bool]] = []

        def visitor(text, cm, tm, font_dict, font_size, _sink=fragments):
            if not text or not text.strip():
                return
            # The declared size is in text-space; the text matrix scales it.
            scale = (abs(tm[0]) + abs(tm[3])) / 2 if tm else 1.0
            size = round((font_size or 0) * scale, 2)
            font = str((font_dict or {}).get("/BaseFont", ""))
            y = float(tm[5]) if tm else 0.0
            _sink.append((y, text.strip(), size, "Bold" in font))

        page.extract_text(visitor_text=visitor)
        pages.append(fragments)

    all_fragments = [f for page in pages for f in page]
    if not all_fragments:
        # Encrypted or image-only PDF: fall back rather than returning nothing.
        return "\n\n".join(p.extract_text() or "" for p in reader.pages), len(reader.pages)

    # Body size = the size carrying the most characters, not the most
    # fragments: a run of short headings must not outvote the prose.
    weight: dict[float, int] = {}
    for _, text, size, _bold in all_fragments:
        weight[size] = weight.get(size, 0) + len(text)
    body_size = max(weight, key=lambda s: weight[s])

    lines: list[str] = []
    for fragments in pages:
        previous_y: float | None = None
        gaps = [
            abs(fragments[i][0] - fragments[i - 1][0])
            for i in range(1, len(fragments))
            if abs(fragments[i][0] - fragments[i - 1][0]) > 0.1
        ]
        typical_gap = sorted(gaps)[len(gaps) // 2] if gaps else 14.0

        for y, text, size, bold in fragments:
            # Running heads and page numbers are set smaller than the body.
            if size < body_size - 1.5:
                previous_y = y
                continue

            if size >= body_size + 6:
                lines.append(f"# {text}")
            elif size >= body_size + 3:
                lines.append(f"## {text}")
            elif bold and size > body_size + 0.4:
                lines.append(f"### {text}")
            else:
                # A gap noticeably larger than the line leading is a paragraph
                # break; reportlab adds space between paragraphs but not
                # between the wrapped lines of one.
                if previous_y is not None and abs(previous_y - y) > 1.5 * typical_gap:
                    lines.append("")
                lines.append(text)
            previous_y = y
        lines.append("")

    return "\n".join(lines), len(reader.pages)


def _extract_docx(path: Path) -> tuple[str, int]:
    from docx import Document
    from docx.table import Table
    from docx.text.paragraph import Paragraph

    document = Document(str(path))
    parts: list[str] = []

    # Walking `document.element.body` rather than `document.paragraphs` keeps
    # paragraphs and tables in their original reading order; iterating the two
    # collections separately would move every table to the end of the text and
    # detach each figure from the prose that introduces it.
    body = document.element.body
    for child in body.iterchildren():
        tag = child.tag.split("}")[-1]
        if tag == "p":
            paragraph = Paragraph(child, document)
            text = paragraph.text.strip()
            if not text:
                continue
            # DOCX records heading level in the paragraph style, so structure
            # is recoverable exactly rather than inferred. Re-emit it as
            # Markdown to match the PDF and Markdown paths.
            style = (paragraph.style.name or "") if paragraph.style else ""
            if style.lower().startswith("heading"):
                tail = style.split()[-1]
                level = int(tail) if tail.isdigit() else 1
                parts.append(f"{'#' * min(level, 4)} {text}")
            elif style.lower() == "title":
                parts.append(f"# {text}")
            else:
                parts.append(text)
        elif tag == "tbl":
            table = Table(child, document)
            for row in table.rows:
                cells = [c.text.strip() for c in row.cells]
                if any(cells):
                    parts.append(" | ".join(cells))

    text = "\n".join(parts)
    return text, max(1, round(len(text) / CHARS_PER_PAGE))


def _extract_md(path: Path) -> tuple[str, int]:
    text = path.read_text(encoding="utf-8")
    return text, max(1, round(len(text) / CHARS_PER_PAGE))


EXTRACTORS = {".pdf": _extract_pdf, ".docx": _extract_docx, ".md": _extract_md}


def _normalise(text: str) -> str:
    """Light cleanup applied at read time.

    Only removes artefacts of extraction itself (page furniture, hyphenation
    across line breaks, redundant blank lines). Substantive cleaning belongs in
    the Bronze -> Silver transform, not here: Bronze is supposed to record what
    arrived.
    """
    text = text.replace("\r\n", "\n").replace("\r", "\n")
    text = re.sub(r"\n?NAJD UNIVERSITY\s*", "\n", text)
    text = re.sub(r"\n?Page \d+\s*\n", "\n", text)
    text = re.sub(r"(\w)-\n(\w)", r"\1\2", text)      # de-hyphenate across a line break
    text = re.sub(r"[ \t]+", " ", text)
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


# --------------------------------------------------------------------------- loading
def load_document(path: Path) -> LoadedDocument:
    extractor = EXTRACTORS.get(path.suffix.lower())
    if extractor is None:
        raise ValueError(f"{path.name}: unsupported format {path.suffix!r}")

    raw_text, page_count = extractor(path)
    content = _normalise(raw_text)

    doc_code = DOC_CODE_RE.search(content)
    version = VERSION_RE.search(content)
    if not doc_code:
        raise ValueError(f"{path.name}: no 'Document code: XXX-YYY-000' found in the extracted text")
    if not version:
        raise ValueError(f"{path.name}: no 'Version: vN.N' found in the extracted text")

    return LoadedDocument(
        path=path,
        fmt=path.suffix.lower().lstrip("."),
        doc_id=doc_code.group(1),
        version=version.group(1),
        content=content,
        page_count=page_count,
    )


def iter_documents(root: Path) -> Iterator[Path]:
    """Every ingestible file under `root`, in a stable order."""
    for path in sorted(root.rglob("*")):
        if path.is_file() and path.suffix.lower() in EXTRACTORS:
            yield path


def load_manifest(manifest_path: Path) -> dict[str, dict[str, Any]]:
    """Sidecar metadata keyed by doc_id, written by the corpus renderer."""
    if not manifest_path.exists():
        raise FileNotFoundError(
            f"corpus manifest not found at {manifest_path}. Run `suka build-corpus` first."
        )
    entries = json.loads(manifest_path.read_text(encoding="utf-8"))
    return {e["doc_id"]: e for e in entries}


def build_envelope_payload(doc: LoadedDocument, meta: dict[str, Any]) -> dict[str, Any]:
    """Assemble the dict that is published to Kafka and validated on arrival."""
    return {
        "doc_id": doc.doc_id,
        "version": doc.version,
        "title": meta["title"],
        "department": meta["department"],
        "author_unit": meta["author_unit"],
        "doc_type": meta["doc_type"],
        "language": meta["language"],
        "effective_date": meta["effective_date"],
        "review_date": meta["review_date"],
        "page_count": doc.page_count,
        "source_file": doc.path.name,
        "content": doc.content,
        "content_sha256": doc.content_sha256,
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
