"""BM25 lexical index: the sparse retrieval leg of hybrid search.

A bi-encoder is good at paraphrase and poor at rare literal tokens. Half the
questions this assistant has to answer contain exactly such tokens: course
codes like `SWE 321`, document codes like `CCS-REG-001`, thresholds like
`75%`. A dense-only retriever will happily return a chunk about a different
course that is semantically "about" the same thing, whereas BM25 matches the
literal token and ranks it first.

That is why the two legs are fused rather than one being chosen: they fail in
different directions.
"""

from __future__ import annotations

import logging
import pickle
import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from ..config import Settings, get_settings

log = logging.getLogger(__name__)

TOKEN_RE = re.compile(r"[a-z0-9]+(?:\.[0-9]+)?")


@dataclass(frozen=True)
class LexicalHit:
    chunk_id: str
    score: float
    text: str
    metadata: dict[str, Any]


def tokenize(text: str) -> list[str]:
    """Lowercase alphanumeric tokens, keeping decimals intact.

    `SWE 321` becomes ["swe", "321"] so a query naming the course matches the
    chunk describing it, and `3.50` survives as one token rather than being
    split into an unhelpful pair.
    """
    return TOKEN_RE.findall(text.lower())


class BM25Index:
    """A picklable BM25 index over the chunk table."""

    def __init__(self, chunk_ids: list[str], texts: list[str], metadatas: list[dict[str, Any]]):
        from rank_bm25 import BM25Okapi

        self.chunk_ids = chunk_ids
        self.texts = texts
        self.metadatas = metadatas
        self._corpus_tokens = [tokenize(t) for t in texts]
        self._bm25 = BM25Okapi(self._corpus_tokens)

    def __len__(self) -> int:
        return len(self.chunk_ids)

    def search(self, query: str, top_k: int) -> list[LexicalHit]:
        scores = self._bm25.get_scores(tokenize(query))
        ranked = sorted(range(len(scores)), key=lambda i: scores[i], reverse=True)[:top_k]
        return [
            LexicalHit(
                chunk_id=self.chunk_ids[i],
                score=float(scores[i]),
                text=self.texts[i],
                metadata=self.metadatas[i],
            )
            for i in ranked
            if scores[i] > 0
        ]

    # ------------------------------------------------------------------ io
    def save(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        # BM25Okapi holds only numpy arrays and plain Python containers, so it
        # pickles cleanly and rebuilding the index on every query is avoided.
        with path.open("wb") as handle:
            pickle.dump(self, handle, protocol=pickle.HIGHEST_PROTOCOL)
        log.info("wrote BM25 index (%d documents) to %s", len(self), path)

    @staticmethod
    def load(path: Path) -> BM25Index:
        if not path.exists():
            raise FileNotFoundError(f"BM25 index not found at {path}. Run `suka index` first.")
        with path.open("rb") as handle:
            return pickle.load(handle)


def build_index(chunks: pd.DataFrame, *, settings: Settings | None = None) -> BM25Index:
    settings = settings or get_settings()
    metadatas = [
        {
            "doc_id": str(r["doc_id"]),
            "doc_title": str(r["doc_title"]),
            "department": str(r["department"]),
            "doc_type": str(r["doc_type"]),
            "doc_version": str(r["doc_version"]),
            "section_path": str(r["section_path"]),
            "source_file": str(r["source_file"]),
            "effective_date": str(r["effective_date"]),
            "chunk_index": int(r["chunk_index"]),
        }
        for _, r in chunks.iterrows()
    ]
    index = BM25Index(
        chunk_ids=chunks["chunk_id"].tolist(),
        texts=chunks["chunk_text"].tolist(),
        metadatas=metadatas,
    )
    index.save(settings.paths.bm25_index)
    return index


def load_index(settings: Settings | None = None) -> BM25Index:
    settings = settings or get_settings()
    return BM25Index.load(settings.paths.bm25_index)
