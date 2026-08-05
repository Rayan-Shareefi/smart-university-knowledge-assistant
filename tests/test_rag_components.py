"""Unit tests for the retrieval pieces that can be tested without models.

Chunking, Reciprocal Rank Fusion and statement segmentation are pure functions,
so they are tested directly rather than through the pipeline. RRF in particular
is worth pinning down: it is four lines of arithmetic that decide the whole
ranking, and an off-by-one in the rank would be invisible end to end.
"""

from __future__ import annotations

from suka.lakehouse.silver import count_sections
from suka.rag.answer import _statements
from suka.rag.chunking import _split_sections, chunk_document
from suka.rag.hybrid import reciprocal_rank_fusion
from suka.rag.lexical import LexicalHit, tokenize
from suka.rag.vector_store import DenseHit


# --------------------------------------------------------------------------- sections
def test_split_sections_tracks_heading_nesting():
    text = (
        "# Attendance Policy\n"
        "Intro paragraph.\n\n"
        "## Article 1: Scope\n"
        "Scope body.\n\n"
        "### 1.1 Detail\n"
        "Detail body.\n\n"
        "## Article 2: Sanctions\n"
        "Sanctions body.\n"
    )
    sections = dict(_split_sections(text))
    assert "Attendance Policy" in sections
    assert "Attendance Policy > Article 1: Scope" in sections
    assert "Attendance Policy > Article 1: Scope > 1.1 Detail" in sections
    # Article 2 is a sibling of Article 1, not a child of 1.1.
    assert "Attendance Policy > Article 2: Sanctions" in sections


def test_split_sections_recognises_flattened_pdf_headings():
    """Headings extracted from a PDF arrive without Markdown markers."""
    text = "Article 1: Scope\nBody one.\n\nArticle 2: Sanctions\nBody two.\n"
    paths = [path for path, _ in _split_sections(text)]
    assert any("Article 1" in p for p in paths)
    assert any("Article 2" in p for p in paths)


def test_count_sections_is_at_least_one():
    assert count_sections("no headings at all here") == 1
    assert count_sections("## Article 1: A\ntext\n## Article 2: B\ntext") == 2


# --------------------------------------------------------------------------- chunking
def test_chunk_document_respects_size_and_keeps_section_path():
    body = "## Article 1: Attendance\n\n" + ("Students must attend classes. " * 80)
    chunks = chunk_document("CCS-REG-002", body, chunk_size=400, chunk_overlap=50)

    assert len(chunks) > 1
    assert all(c.section_path.endswith("Article 1: Attendance") for c in chunks)
    # Overlap is carried from the previous chunk, so allow for it.
    assert all(len(c.text) <= 400 + 50 + 50 for c in chunks)
    assert [c.chunk_index for c in chunks] == list(range(len(chunks)))


def test_chunk_ids_are_unique_and_ordered():
    body = "## A\n\n" + ("word " * 500) + "\n\n## B\n\n" + ("term " * 500)
    chunks = chunk_document("DOC-AAA-001", body, chunk_size=300, chunk_overlap=40)
    ids = [c.chunk_id for c in chunks]
    assert len(ids) == len(set(ids))
    assert ids == sorted(ids)


def test_chunk_overlap_carries_context_forward():
    body = "## Article 1: Rule\n\n" + ("alpha " * 60) + "\n\n" + ("bravo " * 60)
    chunks = chunk_document("DOC-AAA-001", body, chunk_size=200, chunk_overlap=60)
    assert len(chunks) >= 2
    # Some tail of chunk n appears at the head of chunk n+1.
    assert any(chunks[i].text[-20:].strip() and chunks[i].text[-20:].strip() in chunks[i + 1].text
               for i in range(len(chunks) - 1))


# --------------------------------------------------------------------------- RRF
def dense(chunk_id: str, score: float) -> DenseHit:
    return DenseHit(chunk_id=chunk_id, score=score, text=f"text {chunk_id}", metadata={"doc_id": "D"})


def sparse(chunk_id: str, score: float) -> LexicalHit:
    return LexicalHit(chunk_id=chunk_id, score=score, text=f"text {chunk_id}", metadata={"doc_id": "D"})


def test_rrf_scores_match_the_formula():
    fused = reciprocal_rank_fusion([dense("a", 0.9)], [sparse("b", 12.0)], k=60)
    scores = {c.chunk_id: c.rrf_score for c in fused}
    assert scores["a"] == 1 / 61
    assert scores["b"] == 1 / 61


def test_rrf_sums_contributions_when_both_legs_agree():
    fused = reciprocal_rank_fusion(
        [dense("a", 0.9), dense("b", 0.8)],
        [sparse("b", 20.0), sparse("a", 5.0)],
        k=60,
    )
    scores = {c.chunk_id: c.rrf_score for c in fused}
    assert scores["a"] == 1 / 61 + 1 / 62
    assert scores["b"] == 1 / 62 + 1 / 61
    assert abs(scores["a"] - scores["b"]) < 1e-12


def test_rrf_prefers_agreement_over_a_single_strong_hit():
    """A chunk both retrievers merely like beats one only a single leg loves."""
    fused = reciprocal_rank_fusion(
        # 'solo' is rank 1 for dense only; 'both' is rank 2 in each leg.
        [dense("solo", 0.99), dense("both", 0.70)],
        [sparse("x", 30.0), sparse("both", 25.0)],
        k=1,   # a small k sharpens the effect being asserted
    )
    ranking = [c.chunk_id for c in fused]
    assert ranking[0] == "both"


def test_rrf_records_which_leg_found_each_chunk():
    fused = reciprocal_rank_fusion([dense("a", 0.9)], [sparse("a", 3.0), sparse("b", 1.0)], k=60)
    by_id = {c.chunk_id: c for c in fused}
    assert by_id["a"].retrieved_by() == "dense+bm25"
    assert by_id["a"].dense_rank == 1
    assert by_id["a"].lexical_rank == 1
    assert by_id["b"].retrieved_by() == "bm25"
    assert by_id["b"].dense_rank is None


def test_rrf_output_is_sorted_descending():
    fused = reciprocal_rank_fusion(
        [dense(c, 0.5) for c in "abcde"], [sparse(c, 1.0) for c in "edcba"], k=60
    )
    scores = [c.rrf_score for c in fused]
    assert scores == sorted(scores, reverse=True)


# --------------------------------------------------------------------------- tokenisation
def test_tokenize_keeps_course_codes_and_decimals():
    assert tokenize("SWE 321 requires a GPA of 3.50") == ["swe", "321", "requires", "a", "gpa", "of", "3.50"]


def test_tokenize_lowercases_and_drops_punctuation():
    assert tokenize("Attendance: 75%!") == ["attendance", "75"]


# --------------------------------------------------------------------------- statements
def test_statements_split_prose_on_sentence_boundaries():
    text = (
        "The minimum attendance requirement is 75% of scheduled sessions. "
        "A student who falls below it without an accepted excuse is barred from the final examination. "
        "The grade recorded in that case is DN, which counts as a fail."
    )
    assert len(_statements(text)) == 3


def test_statements_drop_sentences_too_short_to_quote():
    """Extraction leaves stray fragments; quoting them would produce noise."""
    out = _statements("The minimum is 75%. Yes. No.")
    assert out == []


def test_statements_group_extracted_table_rows_readably():
    """A PDF table arrives one cell per line; it must not become one blob."""
    table = "Component\nWeight\nCoursework\n30%\nMidterm\n30%\nFinal examination\n40%\nTotal\n100%"
    out = _statements(table)
    assert len(out) >= 1
    joined = " ".join(out)
    assert "|" in joined
    # The label must stay with its value.
    assert "Final examination | 40%" in joined


def test_statements_drop_fragments_that_are_too_short_to_quote():
    assert _statements("ok\nno\nhm") == []
