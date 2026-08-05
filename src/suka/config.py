"""Central configuration for the Smart University Knowledge Assistant.

Every tunable is read from the environment with a sensible default, so the
pipeline runs out of the box but can be repointed (different Kafka broker,
different data root, a hosted LLM) without touching code. See `.env.example`
for the full list.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from functools import lru_cache
from pathlib import Path

try:  # optional - the pipeline runs fine without a .env file
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    load_dotenv = None


# --------------------------------------------------------------------------- helpers
def _repo_root() -> Path:
    """src/suka/config.py -> repo root."""
    return Path(__file__).resolve().parents[2]


def _env(name: str, default: str) -> str:
    value = os.environ.get(name, "")
    return value if value.strip() else default


def _env_int(name: str, default: int) -> int:
    try:
        return int(_env(name, str(default)))
    except ValueError:
        return default


# --------------------------------------------------------------------------- sections
@dataclass(frozen=True)
class KafkaSettings:
    bootstrap_servers: str
    topic_raw: str
    topic_dlq: str
    consumer_group: str
    poll_timeout_ms: int

    @property
    def bootstrap_list(self) -> list[str]:
        return [s.strip() for s in self.bootstrap_servers.split(",") if s.strip()]


@dataclass(frozen=True)
class RagSettings:
    embedding_model: str
    reranker_model: str
    chunk_size: int
    chunk_overlap: int
    retrieval_top_k: int
    rerank_top_n: int
    rrf_k: int
    collection_name: str
    answer_provider: str
    answer_model: str


@dataclass(frozen=True)
class LineageSettings:
    transport: str
    url: str
    namespace: str
    events_file: Path


@dataclass(frozen=True)
class Paths:
    """Every filesystem location the pipeline touches."""

    repo_root: Path
    data_root: Path

    # source corpus
    raw_documents: Path
    raw_documents_update: Path

    # delta lakehouse
    lakehouse: Path
    bronze_documents: Path
    quarantine_documents: Path
    silver_documents: Path
    silver_chunks: Path
    gold_department_summary: Path
    gold_doc_type_summary: Path
    gold_corpus_kpis: Path
    gold_ingestion_quality: Path

    # rag
    vectorstore: Path
    bm25_index: Path

    # observability
    lineage: Path
    evidence: Path
    gx_root: Path

    def ensure(self) -> None:
        """Create the directories the pipeline writes into."""
        for p in (
            self.data_root,
            self.lakehouse,
            self.vectorstore,
            self.lineage,
            self.evidence,
            self.bm25_index.parent,
        ):
            p.mkdir(parents=True, exist_ok=True)


@dataclass(frozen=True)
class Settings:
    paths: Paths
    kafka: KafkaSettings
    rag: RagSettings
    lineage: LineageSettings
    gold_tables: dict[str, Path] = field(default_factory=dict)


# --------------------------------------------------------------------------- factory
@lru_cache(maxsize=1)
def get_settings() -> Settings:
    repo_root = _repo_root()

    if load_dotenv is not None:
        env_file = repo_root / ".env"
        if env_file.exists():
            load_dotenv(env_file, override=False)

    data_root = Path(_env("SUKA_DATA_ROOT", str(repo_root / "data"))).resolve()
    lakehouse = data_root / "lakehouse"

    paths = Paths(
        repo_root=repo_root,
        data_root=data_root,
        raw_documents=data_root / "raw_documents",
        raw_documents_update=data_root / "raw_documents_update",
        lakehouse=lakehouse,
        bronze_documents=lakehouse / "bronze" / "documents",
        quarantine_documents=lakehouse / "quarantine" / "documents",
        silver_documents=lakehouse / "silver" / "documents",
        silver_chunks=lakehouse / "silver" / "document_chunks",
        gold_department_summary=lakehouse / "gold" / "department_summary",
        gold_doc_type_summary=lakehouse / "gold" / "doc_type_summary",
        gold_corpus_kpis=lakehouse / "gold" / "corpus_kpis",
        gold_ingestion_quality=lakehouse / "gold" / "ingestion_quality",
        vectorstore=data_root / "vectorstore",
        bm25_index=data_root / "vectorstore" / "bm25_index.pkl",
        lineage=data_root / "lineage",
        evidence=repo_root / "evidence",
        gx_root=data_root / "gx",
    )

    kafka = KafkaSettings(
        bootstrap_servers=_env("SUKA_KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        topic_raw=_env("SUKA_KAFKA_TOPIC_RAW", "suka.documents.raw"),
        topic_dlq=_env("SUKA_KAFKA_TOPIC_DLQ", "suka.documents.dlq"),
        consumer_group=_env("SUKA_KAFKA_CONSUMER_GROUP", "suka-ingestion"),
        poll_timeout_ms=_env_int("SUKA_KAFKA_POLL_TIMEOUT_MS", 8000),
    )

    rag = RagSettings(
        embedding_model=_env("SUKA_EMBEDDING_MODEL", "sentence-transformers/all-MiniLM-L6-v2"),
        reranker_model=_env("SUKA_RERANKER_MODEL", "cross-encoder/ms-marco-MiniLM-L-6-v2"),
        chunk_size=_env_int("SUKA_CHUNK_SIZE", 900),
        chunk_overlap=_env_int("SUKA_CHUNK_OVERLAP", 150),
        retrieval_top_k=_env_int("SUKA_RETRIEVAL_TOP_K", 50),
        rerank_top_n=_env_int("SUKA_RERANK_TOP_N", 5),
        rrf_k=_env_int("SUKA_RRF_K", 60),
        collection_name=_env("SUKA_COLLECTION_NAME", "suka_document_chunks"),
        answer_provider=_env("SUKA_ANSWER_PROVIDER", "extractive").lower(),
        answer_model=_env("SUKA_ANSWER_MODEL", "claude-sonnet-5"),
    )

    lineage = LineageSettings(
        transport=_env("SUKA_LINEAGE_TRANSPORT", "file").lower(),
        url=_env("OPENLINEAGE_URL", ""),
        namespace=_env("OPENLINEAGE_NAMESPACE", "suka"),
        events_file=paths.lineage / "events.jsonl",
    )

    gold_tables = {
        "department_summary": paths.gold_department_summary,
        "doc_type_summary": paths.gold_doc_type_summary,
        "corpus_kpis": paths.gold_corpus_kpis,
        "ingestion_quality": paths.gold_ingestion_quality,
    }

    return Settings(paths=paths, kafka=kafka, rag=rag, lineage=lineage, gold_tables=gold_tables)
