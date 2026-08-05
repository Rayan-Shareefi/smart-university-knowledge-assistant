"""Hybrid retrieval: dense + BM25, fused with RRF, then reranked.

The retrieval path has three stages, each fixing a weakness of the one before:

  1. **Two independent retrievers.** The bi-encoder finds paraphrase; BM25
     finds literal tokens (course codes, thresholds, document codes).

  2. **Reciprocal Rank Fusion.** The two produce scores on incomparable
     scales - a cosine similarity of 0.71 and a BM25 score of 14.3 cannot be
     added. RRF throws the magnitudes away and fuses on rank alone:

         score(d) = sum over retrievers of  1 / (k + rank(d))

     with k = 60. The constant damps the influence of the very top ranks so a
     document both retrievers merely like can outrank one that a single
     retriever loves, which is precisely the behaviour that makes fusion worth
     doing.

  3. **Cross-encoder reranking.** RRF still only knows about rank agreement, not
     about whether a chunk actually answers the question. The cross-encoder
     reads the query and the chunk together and scores the pair directly. It is
     far too slow to run over the whole corpus, which is why it runs last, over
     the fused shortlist only.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from functools import lru_cache
from typing import Any

from ..config import Settings, get_settings
from . import lexical, vector_store
from .embeddings import embed_query

log = logging.getLogger(__name__)


@dataclass
class RetrievedChunk:
    chunk_id: str
    text: str
    metadata: dict[str, Any]

    dense_rank: int | None = None
    dense_score: float | None = None
    lexical_rank: int | None = None
    lexical_score: float | None = None
    rrf_score: float = 0.0
    rerank_score: float | None = None
    final_rank: int | None = None

    @property
    def doc_id(self) -> str:
        return str(self.metadata.get("doc_id", "unknown"))

    @property
    def citation(self) -> str:
        """Human-readable source reference used in the answer."""
        title = self.metadata.get("doc_title", "Unknown document")
        version = self.metadata.get("doc_version", "")
        section = self.metadata.get("section_path", "")
        parts = [f"{self.doc_id} {version}".strip(), str(title)]
        if section and section.lower() != "preamble":
            parts.append(str(section))
        return " | ".join(p for p in parts if p)

    def retrieved_by(self) -> str:
        if self.dense_rank is not None and self.lexical_rank is not None:
            return "dense+bm25"
        if self.dense_rank is not None:
            return "dense"
        return "bm25"

    def as_dict(self) -> dict[str, Any]:
        return {
            "chunk_id": self.chunk_id,
            "doc_id": self.doc_id,
            "citation": self.citation,
            "retrieved_by": self.retrieved_by(),
            "dense_rank": self.dense_rank,
            "dense_score": round(self.dense_score, 4) if self.dense_score is not None else None,
            "lexical_rank": self.lexical_rank,
            "lexical_score": round(self.lexical_score, 4) if self.lexical_score is not None else None,
            "rrf_score": round(self.rrf_score, 6),
            "rerank_score": round(self.rerank_score, 4) if self.rerank_score is not None else None,
            "final_rank": self.final_rank,
            "chars": len(self.text),
        }


@dataclass
class RetrievalTrace:
    """What each stage did, so the pipeline can be inspected rather than trusted."""

    query: str
    dense_hits: int = 0
    lexical_hits: int = 0
    fused_candidates: int = 0
    reranked: int = 0
    returned: int = 0
    rrf_k: int = 60
    reranker_model: str = ""
    dropped_by_rerank: list[str] = field(default_factory=list)
    promoted_by_rerank: list[str] = field(default_factory=list)

    def as_dict(self) -> dict[str, Any]:
        return {
            "query": self.query,
            "dense_hits": self.dense_hits,
            "lexical_hits": self.lexical_hits,
            "fused_candidates": self.fused_candidates,
            "reranked": self.reranked,
            "returned": self.returned,
            "rrf_k": self.rrf_k,
            "reranker_model": self.reranker_model,
            "dropped_by_rerank": self.dropped_by_rerank,
            "promoted_by_rerank": self.promoted_by_rerank,
        }


# --------------------------------------------------------------------------- fusion
def reciprocal_rank_fusion(
    dense: list[vector_store.DenseHit],
    sparse: list[lexical.LexicalHit],
    *,
    k: int = 60,
) -> list[RetrievedChunk]:
    """Fuse two ranked lists on rank alone."""
    merged: dict[str, RetrievedChunk] = {}

    for rank, hit in enumerate(dense, start=1):
        merged[hit.chunk_id] = RetrievedChunk(
            chunk_id=hit.chunk_id,
            text=hit.text,
            metadata=hit.metadata,
            dense_rank=rank,
            dense_score=hit.score,
            rrf_score=1.0 / (k + rank),
        )

    for rank, hit in enumerate(sparse, start=1):
        contribution = 1.0 / (k + rank)
        existing = merged.get(hit.chunk_id)
        if existing is None:
            merged[hit.chunk_id] = RetrievedChunk(
                chunk_id=hit.chunk_id,
                text=hit.text,
                metadata=hit.metadata,
                lexical_rank=rank,
                lexical_score=hit.score,
                rrf_score=contribution,
            )
        else:
            existing.lexical_rank = rank
            existing.lexical_score = hit.score
            existing.rrf_score += contribution

    return sorted(merged.values(), key=lambda c: c.rrf_score, reverse=True)


# --------------------------------------------------------------------------- reranking
@lru_cache(maxsize=2)
def get_reranker(model_name: str):
    from sentence_transformers import CrossEncoder

    log.info("loading cross-encoder reranker %s", model_name)
    return CrossEncoder(model_name)


def rerank(query: str, candidates: list[RetrievedChunk], *, model_name: str, top_n: int) -> list[RetrievedChunk]:
    if not candidates:
        return []

    model = get_reranker(model_name)
    scores = model.predict(
        [(query, c.text) for c in candidates], show_progress_bar=False, batch_size=32
    )
    for candidate, score in zip(candidates, scores):
        candidate.rerank_score = float(score)

    ordered = sorted(candidates, key=lambda c: c.rerank_score or float("-inf"), reverse=True)[:top_n]
    for position, candidate in enumerate(ordered, start=1):
        candidate.final_rank = position
    return ordered


# --------------------------------------------------------------------------- entry point
def hybrid_search(
    query: str,
    *,
    settings: Settings | None = None,
    top_k: int | None = None,
    top_n: int | None = None,
) -> tuple[list[RetrievedChunk], RetrievalTrace]:
    """Run the full retrieval path and return the reranked chunks plus a trace."""
    settings = settings or get_settings()
    top_k = top_k or settings.rag.retrieval_top_k
    top_n = top_n or settings.rag.rerank_top_n

    trace = RetrievalTrace(query=query, rrf_k=settings.rag.rrf_k, reranker_model=settings.rag.reranker_model)

    # One embedding, used for the dense leg only. BM25 needs no vector.
    query_vector = embed_query(query, model_name=settings.rag.embedding_model)
    dense = vector_store.dense_search(query, top_k=top_k, settings=settings, query_vector=query_vector)
    sparse = lexical.load_index(settings).search(query, top_k=top_k)

    trace.dense_hits = len(dense)
    trace.lexical_hits = len(sparse)

    fused = reciprocal_rank_fusion(dense, sparse, k=settings.rag.rrf_k)
    trace.fused_candidates = len(fused)

    # Rerank a bounded shortlist. The cross-encoder is quadratic in the number
    # of pairs it scores, so handing it the entire fused list would dominate
    # query latency for no measurable gain past the first few dozen.
    shortlist = fused[: max(top_k, top_n)]
    trace.reranked = len(shortlist)

    reranked = rerank(query, shortlist, model_name=settings.rag.reranker_model, top_n=top_n)
    trace.returned = len(reranked)

    pre_rerank_ids = [c.chunk_id for c in shortlist[:top_n]]
    post_rerank_ids = [c.chunk_id for c in reranked]
    trace.dropped_by_rerank = [cid for cid in pre_rerank_ids if cid not in post_rerank_ids]
    trace.promoted_by_rerank = [cid for cid in post_rerank_ids if cid not in pre_rerank_ids]

    log.info(
        "retrieval: dense=%d bm25=%d fused=%d reranked=%d returned=%d",
        trace.dense_hits, trace.lexical_hits, trace.fused_candidates, trace.reranked, trace.returned,
    )
    return reranked, trace
