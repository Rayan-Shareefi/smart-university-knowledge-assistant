"""Render the Markdown corpus sources into the formats the pipeline ingests.

`corpus/source/*.md` is the human-authored, version-controlled source of truth:
YAML front matter plus a Markdown body. Each document declares `render_as`,
and this module renders it into `data/raw_documents/` as a real PDF, a real
DOCX, or plain Markdown.

The indirection is deliberate. If the corpus were shipped as .txt the document
loader would never have to deal with a page tree, a paragraph model, or the
text-extraction noise that real PDFs produce. Rendering to genuine binary
formats means `document_loader.py` is exercising pypdf and python-docx for
real, and `page_count` is a property read off an actual document rather than
a number someone typed into a manifest.
"""

from __future__ import annotations

import json
import logging
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .config import get_settings

log = logging.getLogger(__name__)

FRONT_MATTER_RE = re.compile(r"^---\s*\n(.*?)\n---\s*\n(.*)$", re.DOTALL)

MANIFEST_NAME = "_manifest.json"

REQUIRED_KEYS = {
    "doc_id", "version", "title", "department", "author_unit",
    "doc_type", "language", "effective_date", "review_date", "render_as",
}


@dataclass(frozen=True)
class SourceDocument:
    """One authored corpus file: parsed front matter plus Markdown body."""

    path: Path
    meta: dict[str, str]
    body: str

    @property
    def doc_id(self) -> str:
        return self.meta["doc_id"]

    @property
    def render_as(self) -> str:
        return self.meta["render_as"].lower()


# --------------------------------------------------------------------------- parsing
def _parse_front_matter(text: str) -> dict[str, str]:
    """Minimal YAML reader for `key: value` front matter.

    Deliberately not PyYAML: the front matter is a flat scalar mapping by
    construction, and a hand-rolled reader gives a precise error message
    naming the offending line when an author gets it wrong.
    """
    meta: dict[str, str] = {}
    for lineno, line in enumerate(text.splitlines(), start=1):
        if not line.strip() or line.lstrip().startswith("#"):
            continue
        if ":" not in line:
            raise ValueError(f"front matter line {lineno} is not `key: value`: {line!r}")
        key, _, value = line.partition(":")
        meta[key.strip()] = value.strip().strip("'\"")
    return meta


def parse_source(path: Path) -> SourceDocument:
    raw = path.read_text(encoding="utf-8")
    match = FRONT_MATTER_RE.match(raw)
    if not match:
        raise ValueError(f"{path.name}: missing YAML front matter delimited by ---")

    meta = _parse_front_matter(match.group(1))
    missing = REQUIRED_KEYS - meta.keys()
    if missing:
        raise ValueError(f"{path.name}: front matter missing {sorted(missing)}")
    extra = meta.keys() - REQUIRED_KEYS
    if extra:
        raise ValueError(f"{path.name}: front matter has unexpected keys {sorted(extra)}")

    body = match.group(2).strip()
    if not body:
        raise ValueError(f"{path.name}: empty document body")

    # Every source opens with an H1 repeating the title, which each renderer
    # already emits as the document title. Dropping it here stops the title
    # appearing twice and stops it becoming a section heading that wraps the
    # entire document, which would leave the chunker with one giant section.
    body = re.sub(r"^#\s+.*?\n+", "", body, count=1)

    return SourceDocument(path=path, meta=meta, body=body)


def load_sources(source_dir: Path) -> list[SourceDocument]:
    docs = [parse_source(p) for p in sorted(source_dir.glob("*.md"))]
    seen: dict[str, Path] = {}
    for d in docs:
        if d.doc_id in seen:
            raise ValueError(f"duplicate doc_id {d.doc_id} in {d.path.name} and {seen[d.doc_id].name}")
        seen[d.doc_id] = d.path
    return docs


# --------------------------------------------------------------------------- markdown -> blocks
@dataclass(frozen=True)
class Block:
    kind: str          # heading1 | heading2 | heading3 | para | bullet | table
    text: str = ""
    rows: tuple[tuple[str, ...], ...] = ()


def _strip_inline(md: str) -> str:
    """Remove the inline Markdown a renderer would otherwise print literally."""
    md = re.sub(r"\*\*(.+?)\*\*", r"\1", md)
    md = re.sub(r"(?<!\*)\*(?!\*)(.+?)(?<!\*)\*(?!\*)", r"\1", md)
    md = re.sub(r"`(.+?)`", r"\1", md)
    md = re.sub(r"\[(.+?)\]\((.+?)\)", r"\1", md)
    return md.strip()


def markdown_to_blocks(body: str) -> list[Block]:
    """Parse the Markdown subset the corpus uses into renderable blocks."""
    blocks: list[Block] = []
    lines = body.splitlines()
    i = 0
    para: list[str] = []

    def flush_para() -> None:
        nonlocal para
        if para:
            blocks.append(Block("para", _strip_inline(" ".join(para))))
            para = []

    while i < len(lines):
        line = lines[i]
        stripped = line.strip()

        # --- table: a header row, a separator row, then body rows
        if (
            stripped.startswith("|")
            and i + 1 < len(lines)
            and re.match(r"^\|[\s:|-]+\|$", lines[i + 1].strip())
        ):
            flush_para()
            rows: list[tuple[str, ...]] = []
            header = tuple(_strip_inline(c) for c in stripped.strip("|").split("|"))
            rows.append(header)
            i += 2
            while i < len(lines) and lines[i].strip().startswith("|"):
                cells = tuple(_strip_inline(c) for c in lines[i].strip().strip("|").split("|"))
                rows.append(cells)
                i += 1
            blocks.append(Block("table", rows=tuple(rows)))
            continue

        if not stripped:
            flush_para()
        elif stripped.startswith("### "):
            flush_para()
            blocks.append(Block("heading3", _strip_inline(stripped[4:])))
        elif stripped.startswith("## "):
            flush_para()
            blocks.append(Block("heading2", _strip_inline(stripped[3:])))
        elif stripped.startswith("# "):
            flush_para()
            blocks.append(Block("heading1", _strip_inline(stripped[2:])))
        elif re.match(r"^([-*+]|\d+\.)\s+", stripped):
            flush_para()
            blocks.append(Block("bullet", _strip_inline(re.sub(r"^([-*+]|\d+\.)\s+", "", stripped))))
        else:
            para.append(stripped)
        i += 1

    flush_para()
    return blocks


# --------------------------------------------------------------------------- renderers
def render_pdf(doc: SourceDocument, out_path: Path) -> None:
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_JUSTIFY
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import cm
    from reportlab.platypus import (
        ListFlowable, ListItem, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle,
    )

    styles = getSampleStyleSheet()
    body_style = ParagraphStyle(
        "SukaBody", parent=styles["BodyText"], fontSize=10, leading=14,
        alignment=TA_JUSTIFY, spaceAfter=6,
    )
    cell_style = ParagraphStyle("SukaCell", parent=body_style, fontSize=8.5, leading=11, alignment=0)
    meta_style = ParagraphStyle(
        "SukaMeta", parent=styles["BodyText"], fontSize=8.5, leading=11, textColor=colors.HexColor("#4a5568"),
    )

    def _header_footer(canvas, _doc):
        canvas.saveState()
        canvas.setFont("Helvetica", 7.5)
        canvas.setFillColor(colors.HexColor("#718096"))
        canvas.drawString(2 * cm, A4[1] - 1.2 * cm, "NAJD UNIVERSITY")
        canvas.drawRightString(A4[0] - 2 * cm, A4[1] - 1.2 * cm, f"{doc.meta['doc_id']} {doc.meta['version']}")
        canvas.drawCentredString(A4[0] / 2, 1.2 * cm, f"Page {canvas.getPageNumber()}")
        canvas.restoreState()

    story: list[Any] = [
        Paragraph(doc.meta["title"], styles["Title"]),
        Paragraph(
            f"{doc.meta['department']}<br/>{doc.meta['author_unit']}<br/><br/>"
            f"Document code: {doc.meta['doc_id']} &nbsp;|&nbsp; Version: {doc.meta['version']}<br/>"
            f"Effective: {doc.meta['effective_date']} &nbsp;|&nbsp; Next review: {doc.meta['review_date']}",
            meta_style,
        ),
        Spacer(1, 0.6 * cm),
    ]

    pending_bullets: list[Any] = []

    def flush_bullets() -> None:
        nonlocal pending_bullets
        if pending_bullets:
            story.append(ListFlowable(pending_bullets, bulletType="bullet", leftIndent=14, bulletFontSize=7))
            story.append(Spacer(1, 0.15 * cm))
            pending_bullets = []

    for block in markdown_to_blocks(doc.body):
        if block.kind != "bullet":
            flush_bullets()

        if block.kind == "heading1":
            story.append(Spacer(1, 0.3 * cm))
            story.append(Paragraph(block.text, styles["Heading1"]))
        elif block.kind == "heading2":
            story.append(Spacer(1, 0.25 * cm))
            story.append(Paragraph(block.text, styles["Heading2"]))
        elif block.kind == "heading3":
            story.append(Paragraph(block.text, styles["Heading3"]))
        elif block.kind == "para":
            story.append(Paragraph(block.text, body_style))
        elif block.kind == "bullet":
            pending_bullets.append(ListItem(Paragraph(block.text, body_style), leftIndent=14))
        elif block.kind == "table" and block.rows:
            data = [[Paragraph(c, cell_style) for c in row] for row in block.rows]
            table = Table(data, hAlign="LEFT", repeatRows=1)
            table.setStyle(
                TableStyle([
                    ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#1a365d")),
                    ("TEXTCOLOR", (0, 0), (-1, 0), colors.white),
                    ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#cbd5e0")),
                    ("VALIGN", (0, 0), (-1, -1), "TOP"),
                    ("ROWBACKGROUNDS", (0, 1), (-1, -1), [colors.white, colors.HexColor("#f7fafc")]),
                    ("LEFTPADDING", (0, 0), (-1, -1), 5),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 5),
                    ("TOPPADDING", (0, 0), (-1, -1), 3),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
                ])
            )
            story.append(Spacer(1, 0.2 * cm))
            story.append(table)
            story.append(Spacer(1, 0.3 * cm))

    flush_bullets()
    story.append(PageBreak())
    story.append(Paragraph("Document control", styles["Heading2"]))
    story.append(
        Paragraph(
            f"This document ({doc.meta['doc_id']}, version {doc.meta['version']}) is issued by "
            f"{doc.meta['author_unit']}, {doc.meta['department']}. It takes effect on "
            f"{doc.meta['effective_date']} and is scheduled for review on {doc.meta['review_date']}. "
            "Enquiries should be directed to the issuing unit.",
            body_style,
        )
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    SimpleDocTemplate(
        str(out_path), pagesize=A4,
        leftMargin=2 * cm, rightMargin=2 * cm, topMargin=2 * cm, bottomMargin=2 * cm,
        title=doc.meta["title"], author=doc.meta["author_unit"], subject=doc.meta["doc_id"],
    ).build(story, onFirstPage=_header_footer, onLaterPages=_header_footer)


def render_docx(doc: SourceDocument, out_path: Path) -> None:
    from docx import Document
    from docx.enum.text import WD_ALIGN_PARAGRAPH
    from docx.shared import Pt

    document = Document()

    document.add_heading(doc.meta["title"], level=0)
    meta_para = document.add_paragraph()
    meta_para.alignment = WD_ALIGN_PARAGRAPH.LEFT
    run = meta_para.add_run(
        f"{doc.meta['department']}\n{doc.meta['author_unit']}\n"
        f"Document code: {doc.meta['doc_id']} | Version: {doc.meta['version']}\n"
        f"Effective: {doc.meta['effective_date']} | Next review: {doc.meta['review_date']}"
    )
    run.font.size = Pt(9)
    run.italic = True

    for block in markdown_to_blocks(doc.body):
        if block.kind == "heading1":
            document.add_heading(block.text, level=1)
        elif block.kind == "heading2":
            document.add_heading(block.text, level=2)
        elif block.kind == "heading3":
            document.add_heading(block.text, level=3)
        elif block.kind == "para":
            document.add_paragraph(block.text)
        elif block.kind == "bullet":
            document.add_paragraph(block.text, style="List Bullet")
        elif block.kind == "table" and block.rows:
            ncols = max(len(r) for r in block.rows)
            table = document.add_table(rows=0, cols=ncols)
            table.style = "Light Grid Accent 1"
            for r_i, row in enumerate(block.rows):
                cells_row = table.add_row().cells
                for c_i in range(ncols):
                    text = row[c_i] if c_i < len(row) else ""
                    cells_row[c_i].text = text
                    if r_i == 0:
                        for p in cells_row[c_i].paragraphs:
                            for r in p.runs:
                                r.bold = True

    document.add_page_break()
    document.add_heading("Document control", level=2)
    document.add_paragraph(
        f"This document ({doc.meta['doc_id']}, version {doc.meta['version']}) is issued by "
        f"{doc.meta['author_unit']}, {doc.meta['department']}. It takes effect on "
        f"{doc.meta['effective_date']} and is scheduled for review on {doc.meta['review_date']}."
    )

    out_path.parent.mkdir(parents=True, exist_ok=True)
    document.save(str(out_path))


def render_md(doc: SourceDocument, out_path: Path) -> None:
    """Emit Markdown with a plain-text header block instead of YAML front matter.

    The front matter is authoring metadata. Stripping it forces the loader to
    recover the document's identity from the rendered artefact, exactly as it
    must for the PDF and DOCX paths.
    """
    header = (
        f"# {doc.meta['title']}\n\n"
        f"**{doc.meta['department']}**  \n"
        f"{doc.meta['author_unit']}\n\n"
        f"Document code: {doc.meta['doc_id']} | Version: {doc.meta['version']}  \n"
        f"Effective: {doc.meta['effective_date']} | Next review: {doc.meta['review_date']}\n\n"
        "---\n\n"
    )
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(header + doc.body + "\n", encoding="utf-8")


RENDERERS = {"pdf": render_pdf, "docx": render_docx, "md": render_md}


# --------------------------------------------------------------------------- driver
def build_corpus(source_dir: Path, output_dir: Path, *, clean: bool = True) -> list[dict[str, Any]]:
    """Render every source document into `output_dir/<format>/<doc_id>.<ext>`."""
    docs = load_sources(source_dir)
    if not docs:
        raise ValueError(f"no source documents found in {source_dir}")

    if clean and output_dir.exists():
        shutil.rmtree(output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    manifest: list[dict[str, Any]] = []
    for doc in docs:
        fmt = doc.render_as
        renderer = RENDERERS.get(fmt)
        if renderer is None:
            raise ValueError(f"{doc.path.name}: unknown render_as {fmt!r}, expected one of {sorted(RENDERERS)}")

        out_path = output_dir / fmt / f"{doc.doc_id}.{fmt}"
        renderer(doc, out_path)
        manifest.append(
            {
                "doc_id": doc.doc_id,
                "format": fmt,
                "path": str(out_path),
                "bytes": out_path.stat().st_size,
                **{k: v for k, v in doc.meta.items() if k != "render_as"},
            }
        )
        log.info("rendered %s -> %s (%d bytes)", doc.doc_id, out_path.name, out_path.stat().st_size)

    # Sidecar manifest: the metadata that cannot be recovered from the rendered
    # artefact (department, doc_type, dates). The loader joins on doc_id.
    manifest_path = output_dir / MANIFEST_NAME
    manifest_path.write_text(json.dumps(manifest, indent=2, ensure_ascii=False), encoding="utf-8")
    log.info("wrote manifest %s (%d documents)", manifest_path, len(manifest))

    return manifest


def build_all(*, clean: bool = True) -> dict[str, list[dict[str, Any]]]:
    """Render both the initial corpus and the update batch used by the MERGE demo."""
    settings = get_settings()
    root = settings.paths.repo_root / "corpus"

    result = {"initial": build_corpus(root / "source", settings.paths.raw_documents, clean=clean)}

    update_src = root / "update"
    if update_src.exists() and any(update_src.glob("*.md")):
        result["update"] = build_corpus(update_src, settings.paths.raw_documents_update, clean=clean)
    else:
        result["update"] = []
    return result
