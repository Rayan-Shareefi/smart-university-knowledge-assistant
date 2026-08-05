"""Build both retrieval indexes from the Silver chunk table.

The dense index (Chroma) and the sparse index (BM25) are built in the same
stage from the same DataFrame. Building them separately would let them drift:
a chunk present in one and missing from the other silently weakens fusion for
every query that would have matched it.
"""

from __future__ import annotations

import logging
from typing import Any

from ..config import Settings, get_settings
from ..lakehouse import delta_io
from ..lineage import LineageEmitter, chroma_dataset, delta_dataset
from . import lexical, vector_store

log = logging.getLogger(__name__)


def build_indexes(
    *,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
) -> dict[str, Any]:
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)
    paths = settings.paths

    ds_chunks = delta_dataset(paths.silver_chunks, paths.data_root)
    ds_vectors = chroma_dataset(settings.rag.collection_name, paths.vectorstore)
    ds_bm25 = {"namespace": f"file://{paths.vectorstore.as_posix()}", "name": "bm25_index"}

    with emitter.stage(
        "rag.build_indexes",
        description="Embed Silver chunks into ChromaDB and build the BM25 lexical index",
        inputs=[ds_chunks],
        outputs=[ds_vectors, ds_bm25],
    ) as run:
        chunks = delta_io.read_pandas(paths.silver_chunks)
        if chunks.empty:
            raise ValueError("chunk table is empty; nothing to index")

        dense_stats = vector_store.index_chunks(chunks, settings=settings)
        bm25 = lexical.build_index(chunks, settings=settings)

        if dense_stats["vectors"] != len(chunks):
            raise ValueError(
                f"vector store holds {dense_stats['vectors']} vectors for {len(chunks)} chunks; "
                "the dense and sparse indexes would disagree"
            )

        run.record(chunks=len(chunks), vectors=dense_stats["vectors"], bm25_documents=len(bm25))

    result = {
        "chunks": len(chunks),
        "vectors": dense_stats["vectors"],
        "dimension": dense_stats["dimension"],
        "embedding_model": dense_stats["model"],
        "bm25_documents": len(bm25),
        "collection": dense_stats["collection"],
    }
    log.info("indexes built: %s", result)
    return result
