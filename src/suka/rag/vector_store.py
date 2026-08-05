"""ChromaDB vector store: the dense retrieval leg of hybrid search.

Embeddings are computed explicitly by `embeddings.py` and handed to Chroma
rather than letting the collection own an embedding function. That keeps the
model an explicit, swappable part of the pipeline and means the same vectors
can be reused for evaluation without going back through the store.

The collection is configured for cosine distance. Vectors are already
normalised, so cosine and inner product agree, but stating the metric keeps the
similarity scores interpretable: `1 - distance` is the cosine similarity.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

from ..config import Settings, get_settings
from .embeddings import embed_documents, embed_query

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class DenseHit:
    chunk_id: str
    score: float          # cosine similarity in [-1, 1]
    text: str
    metadata: dict[str, Any]


def get_client(store_path: Path):
    import chromadb

    store_path.mkdir(parents=True, exist_ok=True)
    return chromadb.PersistentClient(path=str(store_path))


def get_collection(settings: Settings | None = None, *, create: bool = True):
    settings = settings or get_settings()
    client = get_client(settings.paths.vectorstore)
    name = settings.rag.collection_name

    if not create:
        return client.get_collection(name)

    try:
        return client.get_or_create_collection(name, metadata={"hnsw:space": "cosine"})
    except Exception:
        # Chroma moved HNSW settings out of `metadata` in later versions; fall
        # back to the collection default rather than failing the whole stage.
        log.warning("could not set hnsw:space explicitly, using collection default")
        return client.get_or_create_collection(name)


def _metadata_for(row: pd.Series) -> dict[str, Any]:
    return {
        "doc_id": str(row["doc_id"]),
        "doc_title": str(row["doc_title"]),
        "department": str(row["department"]),
        "doc_type": str(row["doc_type"]),
        "doc_version": str(row["doc_version"]),
        "section_path": str(row["section_path"]),
        "source_file": str(row["source_file"]),
        "effective_date": str(row["effective_date"]),
        "chunk_index": int(row["chunk_index"]),
    }


def index_chunks(
    chunks: pd.DataFrame,
    *,
    settings: Settings | None = None,
    batch_size: int = 256,
) -> dict[str, Any]:
    """Embed and load every chunk into the collection."""
    settings = settings or get_settings()
    client = get_client(settings.paths.vectorstore)
    name = settings.rag.collection_name

    # The chunk table is rebuilt from Silver on every run, so the collection is
    # rebuilt with it. Upserting into a stale collection would leave vectors
    # for chunks that no longer exist and let deleted text keep being cited.
    try:
        client.delete_collection(name)
        log.info("dropped existing collection %s", name)
    except Exception:
        pass

    collection = get_collection(settings)

    texts = chunks["chunk_text"].tolist()
    log.info("embedding %d chunks with %s", len(texts), settings.rag.embedding_model)
    vectors = embed_documents(texts, model_name=settings.rag.embedding_model)

    total = 0
    for start in range(0, len(chunks), batch_size):
        window = chunks.iloc[start : start + batch_size]
        collection.add(
            ids=window["chunk_id"].tolist(),
            embeddings=vectors[start : start + batch_size].tolist(),
            documents=window["chunk_text"].tolist(),
            metadatas=[_metadata_for(r) for _, r in window.iterrows()],
        )
        total += len(window)
        log.info("  indexed %d/%d chunks", total, len(chunks))

    return {
        "collection": name,
        "vectors": collection.count(),
        "dimension": int(vectors.shape[1]),
        "model": settings.rag.embedding_model,
    }


def dense_search(
    query: str,
    *,
    top_k: int,
    settings: Settings | None = None,
    query_vector: np.ndarray | None = None,
) -> list[DenseHit]:
    settings = settings or get_settings()
    collection = get_collection(settings, create=False)

    vector = query_vector if query_vector is not None else embed_query(
        query, model_name=settings.rag.embedding_model
    )

    result = collection.query(
        query_embeddings=[vector.tolist()],
        n_results=min(top_k, max(collection.count(), 1)),
        include=["documents", "metadatas", "distances"],
    )

    hits: list[DenseHit] = []
    ids = result.get("ids", [[]])[0]
    docs = result.get("documents", [[]])[0]
    metas = result.get("metadatas", [[]])[0]
    dists = result.get("distances", [[]])[0]

    for chunk_id, text, meta, distance in zip(ids, docs, metas, dists):
        hits.append(
            DenseHit(
                chunk_id=chunk_id,
                score=float(1.0 - distance),   # cosine distance -> similarity
                text=text,
                metadata=dict(meta or {}),
            )
        )
    return hits


def collection_stats(settings: Settings | None = None) -> dict[str, Any]:
    settings = settings or get_settings()
    try:
        collection = get_collection(settings, create=False)
        return {"collection": settings.rag.collection_name, "vectors": collection.count()}
    except Exception as exc:
        return {"collection": settings.rag.collection_name, "vectors": 0, "error": str(exc)}
