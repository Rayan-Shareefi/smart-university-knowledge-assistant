"""Sentence-transformer embeddings for chunks and queries.

The model is loaded once per process and cached. Loading it is the single
slowest operation in the pipeline, and the indexing stage embeds several
hundred chunks in one call, so batching matters far more than any per-call
optimisation.

Queries and documents are embedded by the same bi-encoder, and vectors are
L2-normalised so that a cosine index and an inner-product index rank
identically.
"""

from __future__ import annotations

import logging
from functools import lru_cache

import numpy as np

from ..config import get_settings

log = logging.getLogger(__name__)


def _dimension_of(model) -> int:
    """Vector width, across sentence-transformers versions.

    `get_sentence_embedding_dimension` was renamed to `get_embedding_dimension`
    in sentence-transformers 5; calling the old name still works but emits a
    FutureWarning on every load, which is noise in every log and, on Windows,
    is enough to make PowerShell treat the run as failed.
    """
    getter = getattr(model, "get_embedding_dimension", None) or model.get_sentence_embedding_dimension
    return int(getter())


@lru_cache(maxsize=2)
def get_encoder(model_name: str | None = None):
    from sentence_transformers import SentenceTransformer

    model_name = model_name or get_settings().rag.embedding_model
    log.info("loading embedding model %s", model_name)
    model = SentenceTransformer(model_name)
    log.info("embedding model ready: %s (dimension %d)", model_name, _dimension_of(model))
    return model


def embedding_dimension(model_name: str | None = None) -> int:
    return _dimension_of(get_encoder(model_name))


def embed_documents(texts: list[str], *, model_name: str | None = None, batch_size: int = 64) -> np.ndarray:
    model = get_encoder(model_name)
    return model.encode(
        texts,
        batch_size=batch_size,
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=False,
    )


def embed_query(text: str, *, model_name: str | None = None) -> np.ndarray:
    model = get_encoder(model_name)
    return model.encode(
        [text], convert_to_numpy=True, normalize_embeddings=True, show_progress_bar=False
    )[0]
