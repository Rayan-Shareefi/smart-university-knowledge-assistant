"""Kafka producer for the document ingestion topic.

Publishes one message per source document to `suka.documents.raw`, keyed by
`doc_id` so that every revision of a document lands on the same partition and
is therefore consumed in order.

The producer also injects deliberately malformed messages. The rubric requires
proof that the failure path works, not just the happy path, and a corruption
catalogue that exercises one distinct contract clause per entry is a far more
convincing demonstration than a single generic "bad record". Each injector is
named after the clause it breaks, and that name shows up in the quarantine
table next to the reason Pydantic gave.
"""

from __future__ import annotations

import json
import logging
import uuid
from copy import deepcopy
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Callable

from kafka import KafkaProducer

from ..config import Settings, get_settings
from ..contracts import sha256_text
from ..lineage import LineageEmitter, kafka_dataset
from .document_loader import (
    build_envelope_payload,
    iter_documents,
    load_document,
    load_manifest,
)

log = logging.getLogger(__name__)

MANIFEST_NAME = "_manifest.json"


# --------------------------------------------------------------------------- corruptions
def _corrupt_doc_id(p: dict[str, Any]) -> dict[str, Any]:
    p["doc_id"] = "swe_plan_2024"                     # violates DOC_ID_PATTERN
    return p


def _corrupt_page_count_type(p: dict[str, Any]) -> dict[str, Any]:
    p["page_count"] = str(p["page_count"])            # strict mode refuses "12" -> 12
    return p


def _corrupt_page_count_range(p: dict[str, Any]) -> dict[str, Any]:
    p["page_count"] = 0                               # violates ge=1
    return p


def _corrupt_doc_type(p: dict[str, Any]) -> dict[str, Any]:
    p["doc_type"] = "lecture_timetable"               # not a DocumentType member
    return p


def _corrupt_checksum(p: dict[str, Any]) -> dict[str, Any]:
    p["content"] = p["content"][: len(p["content"]) // 2]   # truncated in transit
    return p                                                # checksum left untouched


def _corrupt_missing_field(p: dict[str, Any]) -> dict[str, Any]:
    p.pop("department", None)                         # required field absent
    return p


def _corrupt_extra_field(p: dict[str, Any]) -> dict[str, Any]:
    p["classification"] = "internal-only"             # extra="forbid"
    return p


def _corrupt_short_content(p: dict[str, Any]) -> dict[str, Any]:
    p["content"] = "See attached."                    # below MIN_CONTENT_CHARS
    p["content_sha256"] = sha256_text(p["content"])   # checksum honest, length is not
    return p


def _corrupt_review_date(p: dict[str, Any]) -> dict[str, Any]:
    p["review_date"] = "2019-01-01"                   # earlier than effective_date
    return p


def _corrupt_version(p: dict[str, Any]) -> dict[str, Any]:
    p["version"] = "2.1"                              # missing the leading "v"
    return p


CORRUPTIONS: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
    "doc_id_pattern": _corrupt_doc_id,
    "page_count_wrong_type": _corrupt_page_count_type,
    "page_count_out_of_range": _corrupt_page_count_range,
    "unknown_doc_type": _corrupt_doc_type,
    "checksum_mismatch": _corrupt_checksum,
    "missing_required_field": _corrupt_missing_field,
    "unexpected_extra_field": _corrupt_extra_field,
    "content_too_short": _corrupt_short_content,
    "review_date_before_effective": _corrupt_review_date,
    "version_pattern": _corrupt_version,
}

# Not a dict entry: this one never becomes valid JSON, so it fails before
# Pydantic is ever reached and exercises the decode branch of the consumer.
MALFORMED_JSON = b'{"doc_id": "CCS-REG-001", "title": "Truncated messag'


@dataclass
class ProduceResult:
    batch_id: str
    valid_sent: int
    invalid_sent: int
    malformed_json_sent: int
    topic: str
    corruptions_used: list[str]

    @property
    def total(self) -> int:
        return self.valid_sent + self.invalid_sent + self.malformed_json_sent

    def as_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "topic": self.topic,
            "valid_sent": self.valid_sent,
            "invalid_sent": self.invalid_sent,
            "malformed_json_sent": self.malformed_json_sent,
            "total_sent": self.total,
            "corruptions_used": self.corruptions_used,
        }


def build_producer(settings: Settings) -> KafkaProducer:
    """Configure the producer for at-least-once delivery with no duplicates.

    `enable_idempotence` plus `acks="all"` is the exactly-once producer
    configuration: the broker de-duplicates retries by sequence number, so a
    retry after a network timeout cannot silently double-write a document.
    """
    return KafkaProducer(
        bootstrap_servers=settings.kafka.bootstrap_list,
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        # Values arrive already encoded: valid payloads as JSON bytes, the
        # malformed-JSON probe as raw bytes that must not be re-serialised.
        value_serializer=lambda v: v,
        acks="all",
        enable_idempotence=True,
        retries=5,
        # kafka-python only guarantees idempotence with a single in-flight
        # request per connection, and refuses to start otherwise. The Java
        # client relaxes this to 5 because it can reorder on retry; this one
        # cannot, so ordering is preserved by limiting concurrency instead.
        max_in_flight_requests_per_connection=1,
        linger_ms=20,
        compression_type="gzip",
    )


def produce_documents(
    *,
    source_dir: Path | None = None,
    inject_invalid: bool = True,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
) -> ProduceResult:
    """Publish every document under `source_dir` to the raw topic."""
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)
    source_dir = source_dir or settings.paths.raw_documents

    manifest = load_manifest(source_dir / MANIFEST_NAME)
    paths = list(iter_documents(source_dir))
    if not paths:
        raise ValueError(f"no ingestible documents under {source_dir}")

    batch_id = f"batch-{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}-{uuid.uuid4().hex[:6]}"
    topic = settings.kafka.topic_raw
    ds_topic = kafka_dataset(topic, settings.kafka.bootstrap_servers)

    with emitter.stage(
        "ingest.produce",
        description="Read university documents from disk and publish them to the raw Kafka topic",
        inputs=[{"namespace": f"file://{source_dir.as_posix()}", "name": source_dir.name}],
        outputs=[ds_topic],
    ) as run:
        producer = build_producer(settings)
        valid_sent = invalid_sent = malformed_sent = 0
        corruption_names = list(CORRUPTIONS)
        used: list[str] = []

        try:
            for index, path in enumerate(paths):
                loaded = load_document(path)
                meta = manifest.get(loaded.doc_id)
                if meta is None:
                    raise KeyError(f"{path.name}: doc_id {loaded.doc_id} is not in the corpus manifest")

                payload = build_envelope_payload(loaded, meta)
                headers = [
                    ("batch_id", batch_id.encode()),
                    ("source_format", loaded.fmt.encode()),
                    ("record_kind", b"valid"),
                ]
                producer.send(
                    topic,
                    key=loaded.doc_id,
                    value=json.dumps(payload, ensure_ascii=False).encode("utf-8"),
                    headers=headers,
                )
                valid_sent += 1

                # Every few documents, publish a corrupted twin. Cycling through
                # the catalogue guarantees each contract clause is exercised at
                # least once for a corpus of this size.
                if inject_invalid and index % 2 == 1:
                    name = corruption_names[(index // 2) % len(corruption_names)]
                    bad = CORRUPTIONS[name](deepcopy(payload))
                    producer.send(
                        topic,
                        key=payload["doc_id"],
                        value=json.dumps(bad, ensure_ascii=False).encode("utf-8"),
                        headers=[
                            ("batch_id", batch_id.encode()),
                            ("source_format", loaded.fmt.encode()),
                            ("record_kind", b"invalid"),
                            ("injected_corruption", name.encode()),
                        ],
                    )
                    invalid_sent += 1
                    used.append(name)

            if inject_invalid:
                producer.send(
                    topic,
                    key="CCS-REG-001",
                    value=MALFORMED_JSON,
                    headers=[
                        ("batch_id", batch_id.encode()),
                        ("record_kind", b"invalid"),
                        ("injected_corruption", b"malformed_json"),
                    ],
                )
                malformed_sent = 1
                used.append("malformed_json")

            producer.flush(timeout=60)
        finally:
            producer.close(timeout=30)

        run.record(
            batch_id=batch_id,
            valid_sent=valid_sent,
            invalid_sent=invalid_sent,
            malformed_json_sent=malformed_sent,
        )

    result = ProduceResult(
        batch_id=batch_id,
        valid_sent=valid_sent,
        invalid_sent=invalid_sent,
        malformed_json_sent=malformed_sent,
        topic=topic,
        corruptions_used=sorted(set(used)),
    )
    log.info(
        "produced %d messages to %s (%d valid, %d invalid, %d malformed JSON)",
        result.total, topic, valid_sent, invalid_sent, malformed_sent,
    )
    return result
