"""The corpus must stay internally consistent and structurally valid.

The RAG evaluation asserts that specific answers are correct. Those assertions
are only meaningful if the corpus actually says what `CANONICAL_FACTS.md`
claims it says, so these tests check the corpus itself rather than the
pipeline. An edit that changes the passing GPA in one document but not the
others fails here, loudly, instead of silently making an evaluation question
unanswerable.
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

from suka.contracts import DOC_ID_PATTERN, VERSION_PATTERN, DocumentType
from suka.corpus import REQUIRED_KEYS, load_sources, markdown_to_blocks, parse_source

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_DIR = REPO_ROOT / "corpus" / "source"
UPDATE_DIR = REPO_ROOT / "corpus" / "update"


@pytest.fixture(scope="module")
def sources():
    return load_sources(SOURCE_DIR)


# --------------------------------------------------------------------------- structure
def test_corpus_is_not_empty(sources):
    assert len(sources) >= 20


def test_every_document_has_exactly_the_required_front_matter(sources):
    for doc in sources:
        assert set(doc.meta) == REQUIRED_KEYS, f"{doc.path.name} front matter mismatch"


def test_doc_ids_are_unique_and_well_formed(sources):
    seen = set()
    for doc in sources:
        assert re.match(DOC_ID_PATTERN, doc.doc_id), f"{doc.path.name}: bad doc_id {doc.doc_id}"
        assert doc.doc_id not in seen, f"duplicate doc_id {doc.doc_id}"
        seen.add(doc.doc_id)


def test_versions_are_well_formed(sources):
    for doc in sources:
        assert re.match(VERSION_PATTERN, doc.meta["version"]), doc.path.name


def test_doc_types_are_contract_members(sources):
    valid = {t.value for t in DocumentType}
    for doc in sources:
        assert doc.meta["doc_type"] in valid, f"{doc.path.name}: {doc.meta['doc_type']}"


def test_review_date_is_after_effective_date(sources):
    for doc in sources:
        assert doc.meta["review_date"] > doc.meta["effective_date"], doc.path.name


def test_render_targets_are_supported(sources):
    for doc in sources:
        assert doc.render_as in {"pdf", "docx", "md"}, doc.path.name


def test_every_format_is_represented(sources):
    formats = {doc.render_as for doc in sources}
    assert formats == {"pdf", "docx", "md"}, (
        "the corpus must exercise all three loaders, not just one"
    )


def test_bodies_are_substantial(sources):
    for doc in sources:
        words = len(doc.body.split())
        assert 400 <= words <= 2000, f"{doc.path.name} has {words} words"


def test_every_document_states_its_own_code_in_the_body(sources):
    """The loader recovers doc_id from the rendered text, so it must be there."""
    for doc in sources:
        assert doc.doc_id in doc.body, f"{doc.path.name} never mentions {doc.doc_id}"


def test_markdown_parses_into_blocks(sources):
    for doc in sources:
        blocks = markdown_to_blocks(doc.body)
        assert blocks, doc.path.name
        assert any(b.kind.startswith("heading") for b in blocks), f"{doc.path.name} has no headings"


# --------------------------------------------------------------------------- canonical facts
CANONICAL_CLAIMS = [
    ("132", "credit hours for a bachelor's degree"),
    ("75%", "minimum attendance"),
    ("2.00", "minimum graduation GPA"),
    ("3.50", "merit scholarship GPA"),
    ("40%", "final examination weight"),
    ("SAR 1,000", "merit scholarship stipend"),
    ("42", "MSc credit hours"),
    ("SAR 2", "library overdue fine"),
    ("80%", "secondary school admission average"),
]


@pytest.mark.parametrize(("value", "what"), CANONICAL_CLAIMS)
def test_canonical_value_appears_somewhere_in_the_corpus(sources, value, what):
    corpus_text = "\n".join(doc.body for doc in sources)
    assert value in corpus_text, f"no document states the {what} ({value})"


def test_no_document_contradicts_the_graduation_gpa(sources):
    """2.00 is the graduating GPA everywhere; nothing may claim a different one."""
    pattern = re.compile(r"minimum cumulative GPA of (\d\.\d\d)", re.IGNORECASE)
    for doc in sources:
        for match in pattern.finditer(doc.body):
            # 3.00 is the postgraduate threshold and is legitimate in the
            # graduate-studies documents only.
            if match.group(1) == "3.00":
                assert doc.meta["department"] == "Deanship of Graduate Studies", (
                    f"{doc.path.name} claims a 3.00 minimum outside graduate studies"
                )
            else:
                assert match.group(1) == "2.00", (
                    f"{doc.path.name} claims a graduation GPA of {match.group(1)}, not 2.00"
                )


def test_canonical_facts_file_exists_and_is_referenced():
    facts = REPO_ROOT / "corpus" / "CANONICAL_FACTS.md"
    assert facts.exists()
    text = facts.read_text(encoding="utf-8")
    assert "132" in text and "75%" in text and "2.00" in text


# --------------------------------------------------------------------------- study-plan arithmetic
SUBTOTAL_RE = re.compile(r"\|\s*\**Semester subtotal\**\s*\|\s*\**(\d+)\**\s*\|")


def _semester_subtotals(body: str) -> list[int]:
    """Credit-hour subtotal stated at the end of each semester table."""
    return [int(m) for m in SUBTOTAL_RE.findall(body)]


def _undergraduate_plans(sources):
    """Bachelor's study plans only.

    The MSc plan is also a `study_plan`, but it runs four semesters to 42
    credit hours, so the 132-over-eight-semesters rule does not apply to it.
    """
    return [
        d for d in sources
        if d.meta["doc_type"] == "study_plan"
        and d.meta["department"] != "Deanship of Graduate Studies"
    ]


def test_undergraduate_study_plans_sum_to_132(sources):
    """The eight semester subtotals must add up to the 132 the corpus promises.

    A study plan whose arithmetic does not close is not a cosmetic problem: it
    is the document a student is told to trust, and the RAG stage quotes it
    verbatim.
    """
    plans = _undergraduate_plans(sources)
    assert len(plans) >= 3, "expected the SWE, CSC and DSA study plans"

    for plan in plans:
        subtotals = _semester_subtotals(plan.body)
        assert len(subtotals) == 8, (
            f"{plan.path.name}: found {len(subtotals)} semester subtotals, expected 8"
        )
        assert sum(subtotals) == 132, (
            f"{plan.path.name}: subtotals {subtotals} sum to {sum(subtotals)}, not 132"
        )


def test_study_plan_prose_matches_its_own_arithmetic(sources):
    """A plan claiming a credit count at Semester 6 must match its own tables.

    All three plans originally claimed a student "reaches exactly 100 credit
    hours at the end of Semester 6" while their own subtotals summed to 102.
    Nothing caught it, because the claim is prose and the evidence is a table.
    """
    claim = re.compile(
        r"(?:reaches|completes) (\d+) credit hours (?:at|by) the end of Semester 6"
    )
    checked = 0

    for plan in _undergraduate_plans(sources):
        match = claim.search(plan.body)
        if not match:
            continue
        checked += 1
        stated = int(match.group(1))
        actual = sum(_semester_subtotals(plan.body)[:6])
        assert stated == actual, (
            f"{plan.path.name} claims {stated} credit hours by Semester 6, "
            f"but its own subtotals sum to {actual}"
        )
        assert actual >= 100, (
            f"{plan.path.name}: {actual} credit hours does not meet the 100 hour "
            "prerequisite for SWE 498"
        )

    assert checked >= 3, f"only {checked} study plans stated a Semester 6 credit count"


# --------------------------------------------------------------------------- update batch
@pytest.mark.skipif(not UPDATE_DIR.exists(), reason="update batch not present")
def test_update_batch_is_valid_and_exercises_both_merge_branches():
    updates = load_sources(UPDATE_DIR)
    if not updates:
        pytest.skip("update batch is empty")

    source_ids = {doc.doc_id for doc in load_sources(SOURCE_DIR)}
    update_ids = {doc.doc_id for doc in updates}

    revisions = update_ids & source_ids
    inserts = update_ids - source_ids

    assert revisions, "the update batch must revise at least one existing document (MERGE update branch)"
    assert inserts, "the update batch must add at least one new document (MERGE insert branch)"


@pytest.mark.skipif(not UPDATE_DIR.exists(), reason="update batch not present")
def test_revisions_raise_the_version():
    updates = {doc.doc_id: doc for doc in load_sources(UPDATE_DIR)}
    originals = {doc.doc_id: doc for doc in load_sources(SOURCE_DIR)}

    def as_tuple(version: str) -> tuple[int, ...]:
        return tuple(int(p) for p in version.lstrip("v").split("."))

    for doc_id, updated in updates.items():
        if doc_id in originals:
            assert as_tuple(updated.meta["version"]) > as_tuple(originals[doc_id].meta["version"]), (
                f"{doc_id} revision does not raise the version"
            )


# --------------------------------------------------------------------------- parser guards
def test_parse_source_rejects_missing_front_matter(tmp_path):
    bad = tmp_path / "bad.md"
    bad.write_text("# No front matter\n\nbody", encoding="utf-8")
    with pytest.raises(ValueError, match="front matter"):
        parse_source(bad)


def test_parse_source_rejects_unexpected_keys(tmp_path):
    bad = tmp_path / "bad.md"
    bad.write_text(
        "---\n"
        "doc_id: AAA-BBB-001\nversion: v1.0\ntitle: T\ndepartment: D\nauthor_unit: U\n"
        "doc_type: faq\nlanguage: en\neffective_date: 2024-01-01\nreview_date: 2025-01-01\n"
        "render_as: md\nsurprise: yes\n"
        "---\n\n# T\n\nbody\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="unexpected keys"):
        parse_source(bad)
