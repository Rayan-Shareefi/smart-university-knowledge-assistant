"""Grounded answer generation with citations.

Two providers, selected by `SUKA_ANSWER_PROVIDER`:

  `extractive` (default)  Builds the answer from sentences taken verbatim out
                          of the retrieved chunks. It cannot hallucinate,
                          because it never writes a word that is not already in
                          a source document, and it needs no API key, so the
                          pipeline runs end to end offline.

  `anthropic`             Sends the retrieved context to Claude with
                          instructions to answer only from that context and to
                          cite it. Produces fluent prose; requires a key.

Both paths obey the same two rules: every answer carries citations back to the
`doc_id` and section it came from, and when retrieval finds nothing relevant
the assistant says so instead of guessing. An assistant that invents a
graduation requirement is worse than one that admits it does not know.
"""

from __future__ import annotations

import logging
import os
import re
from dataclasses import dataclass, field
from typing import Any

from ..config import Settings, get_settings
from .hybrid import RetrievalTrace, RetrievedChunk, hybrid_search

log = logging.getLogger(__name__)

# Cross-encoder relevance below this is treated as "nothing relevant found".
# ms-marco cross-encoders emit logits roughly in [-11, +11]; a chunk scoring
# below -6 is reliably off topic.
RELEVANCE_FLOOR = -6.0

REFUSAL = (
    "I could not find an answer to that in the university documents I have indexed. "
    "Try rephrasing the question, or check with the issuing deanship directly."
)

STOPWORDS = {
    "a", "an", "the", "is", "are", "was", "were", "be", "been", "being", "of", "to", "in", "on",
    "for", "with", "at", "by", "from", "and", "or", "but", "if", "then", "than", "that", "this",
    "these", "those", "it", "its", "as", "how", "what", "when", "where", "which", "who", "whom",
    "why", "can", "do", "does", "did", "will", "would", "should", "could", "may", "might", "must",
    "i", "you", "we", "they", "he", "she", "my", "our", "your", "their", "many", "much", "there",
}

SENTENCE_SPLIT_RE = re.compile(r"(?<=[.!?])\s+(?=[A-Z(0-9])")
TOKEN_RE = re.compile(r"[a-z0-9]+(?:\.[0-9]+)?")


@dataclass
class Citation:
    marker: int
    chunk_id: str
    doc_id: str
    reference: str
    section: str
    rerank_score: float | None

    def as_dict(self) -> dict[str, Any]:
        return {
            "marker": self.marker,
            "chunk_id": self.chunk_id,
            "doc_id": self.doc_id,
            "reference": self.reference,
            "section": self.section,
            "rerank_score": self.rerank_score,
        }


@dataclass
class Answer:
    question: str
    text: str
    citations: list[Citation] = field(default_factory=list)
    contexts: list[RetrievedChunk] = field(default_factory=list)
    trace: RetrievalTrace | None = None
    provider: str = "extractive"
    answered: bool = True

    @property
    def cited_doc_ids(self) -> list[str]:
        seen: list[str] = []
        for c in self.citations:
            if c.doc_id not in seen:
                seen.append(c.doc_id)
        return seen

    def render(self) -> str:
        if not self.answered:
            return self.text
        lines = [self.text, "", "Sources:"]
        lines.extend(f"  [{c.marker}] {c.reference}" for c in self.citations)
        return "\n".join(lines)

    def as_dict(self) -> dict[str, Any]:
        return {
            "question": self.question,
            "answer": self.text,
            "answered": self.answered,
            "provider": self.provider,
            "citations": [c.as_dict() for c in self.citations],
            "cited_doc_ids": self.cited_doc_ids,
            "retrieval": self.trace.as_dict() if self.trace else None,
            "contexts": [c.as_dict() for c in self.contexts],
        }


# --------------------------------------------------------------------------- helpers
def _tokens(text: str) -> set[str]:
    return {t for t in TOKEN_RE.findall(text.lower()) if t not in STOPWORDS and len(t) > 1}


def _build_citations(chunks: list[RetrievedChunk]) -> list[Citation]:
    return [
        Citation(
            marker=i,
            chunk_id=c.chunk_id,
            doc_id=c.doc_id,
            reference=c.citation,
            section=str(c.metadata.get("section_path", "")),
            rerank_score=round(c.rerank_score, 3) if c.rerank_score is not None else None,
        )
        for i, c in enumerate(chunks, start=1)
    ]


# --------------------------------------------------------------------------- extractive
def _extractive_answer(question: str, chunks: list[RetrievedChunk], *, max_sentences: int = 4) -> str:
    """Select the sentences from the retrieved chunks that best answer the question."""
    query_tokens = _tokens(question)
    scored: list[tuple[float, int, str]] = []

    for rank, chunk in enumerate(chunks):
        sentences = [s.strip() for s in SENTENCE_SPLIT_RE.split(chunk.text) if len(s.strip()) > 30]
        for position, sentence in enumerate(sentences):
            overlap = len(query_tokens & _tokens(sentence))
            if overlap == 0:
                continue
            # Weight by query-term overlap, then prefer sentences from
            # better-ranked chunks and from earlier in the chunk, where
            # regulations state the rule before elaborating on exceptions.
            score = overlap / (1 + 0.35 * rank + 0.08 * position)
            # A sentence carrying a number is usually the one that actually
            # answers a question about a threshold, a fee or a credit count.
            if re.search(r"\d", sentence):
                score *= 1.4
            scored.append((score, rank + 1, sentence))

    if not scored:
        # Nothing overlapped lexically; fall back to the opening of the
        # best-reranked chunk rather than returning nothing at all.
        best = chunks[0]
        opening = SENTENCE_SPLIT_RE.split(best.text)[:2]
        return " ".join(s.strip() for s in opening) + " [1]"

    scored.sort(key=lambda t: t[0], reverse=True)

    chosen: list[tuple[int, str]] = []
    seen: set[str] = set()
    for _, marker, sentence in scored:
        key = sentence[:80].lower()
        if key in seen:
            continue
        seen.add(key)
        chosen.append((marker, sentence))
        if len(chosen) >= max_sentences:
            break

    return " ".join(f"{sentence.rstrip()} [{marker}]" for marker, sentence in chosen)


# --------------------------------------------------------------------------- anthropic
ANTHROPIC_SYSTEM = """You are the Najd University knowledge assistant.

Answer ONLY from the numbered context passages provided. Follow these rules exactly:
- Cite every factual claim with the bracketed marker of the passage it came from, e.g. [2].
- If the passages do not contain the answer, reply exactly: NOT_IN_CONTEXT
- Never use knowledge from outside the passages, and never guess a number.
- Be concise: three sentences at most.
- Quote thresholds, credit hours, fees and dates exactly as they appear."""


def _anthropic_answer(question: str, chunks: list[RetrievedChunk], model: str) -> str | None:
    api_key = os.environ.get("ANTHROPIC_API_KEY", "").strip()
    if not api_key:
        log.warning("SUKA_ANSWER_PROVIDER=anthropic but ANTHROPIC_API_KEY is empty; using extractive")
        return None

    try:
        import anthropic
    except ImportError:
        log.warning("anthropic package not installed; using extractive answering")
        return None

    context = "\n\n".join(
        f"[{i}] (source: {c.citation})\n{c.text}" for i, c in enumerate(chunks, start=1)
    )
    try:
        client = anthropic.Anthropic(api_key=api_key)
        response = client.messages.create(
            model=model,
            max_tokens=600,
            system=ANTHROPIC_SYSTEM,
            messages=[{"role": "user", "content": f"Context passages:\n\n{context}\n\nQuestion: {question}"}],
        )
        text = "".join(block.text for block in response.content if block.type == "text").strip()
        return text or None
    except Exception as exc:
        log.warning("Anthropic call failed (%s); using extractive answering", exc)
        return None


# --------------------------------------------------------------------------- entry point
def answer_question(
    question: str,
    *,
    settings: Settings | None = None,
    top_n: int | None = None,
) -> Answer:
    settings = settings or get_settings()
    chunks, trace = hybrid_search(question, settings=settings, top_n=top_n)

    if not chunks:
        return Answer(question=question, text=REFUSAL, trace=trace, answered=False,
                      provider=settings.rag.answer_provider)

    best = chunks[0].rerank_score
    if best is not None and best < RELEVANCE_FLOOR:
        log.info("top rerank score %.2f is below the relevance floor %.1f; refusing", best, RELEVANCE_FLOOR)
        return Answer(question=question, text=REFUSAL, contexts=chunks, trace=trace, answered=False,
                      provider=settings.rag.answer_provider)

    citations = _build_citations(chunks)
    provider = settings.rag.answer_provider

    text: str | None = None
    if provider == "anthropic":
        text = _anthropic_answer(question, chunks, settings.rag.answer_model)
        if text is not None and "NOT_IN_CONTEXT" in text:
            return Answer(question=question, text=REFUSAL, contexts=chunks, trace=trace,
                          answered=False, provider="anthropic")
        if text is None:
            provider = "extractive"

    if text is None:
        text = _extractive_answer(question, chunks)

    # Only keep citations the answer actually refers to, so the source list
    # cannot imply support the answer never claimed.
    used = {int(m) for m in re.findall(r"\[(\d+)\]", text)}
    if used:
        citations = [c for c in citations if c.marker in used]

    return Answer(
        question=question,
        text=text,
        citations=citations,
        contexts=chunks,
        trace=trace,
        provider=provider,
        answered=True,
    )
