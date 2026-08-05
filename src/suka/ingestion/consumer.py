"""Validating Kafka consumer: the ingestion boundary.

Every message drawn off `suka.documents.raw` is validated against the
`DocumentEnvelope` contract before anything is written. The two outcomes are
kept strictly apart:

    valid    -> appended to the Bronze Delta table
    invalid  -> published to the dead-letter topic AND written to the
                quarantine Delta table, together with the reason it failed

Nothing that fails validation reaches Bronze, so no downstream stage ever has
to defend against a malformed document. Offsets are committed only after the
Delta write has succeeded, so a crash mid-batch replays rather than silently
dropping messages.
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

import pandas as pd
from kafka import KafkaConsumer, KafkaProducer
from pydantic import ValidationError

from ..config import Settings, get_settings
from ..contracts import DocumentEnvelope, QuarantineRecord, is_json_decode_error, validate_message
from ..lakehouse import delta_io
from ..lakehouse.schemas import BRONZE_DOCUMENTS, QUARANTINE_DOCUMENTS, schema_fields
from ..lineage import LineageEmitter, delta_dataset, kafka_dataset

log = logging.getLogger(__name__)


@dataclass
class ConsumeResult:
    batch_id: str
    consumed: int = 0
    accepted: int = 0
    rejected: int = 0
    bronze_version: int | None = None
    quarantine_version: int | None = None
    rejection_reasons: dict[str, int] = field(default_factory=dict)
    corruptions_caught: dict[str, int] = field(default_factory=dict)

    @property
    def rejection_rate_pct(self) -> float:
        return round(100.0 * self.rejected / self.consumed, 2) if self.consumed else 0.0

    def as_dict(self) -> dict[str, Any]:
        return {
            "batch_id": self.batch_id,
            "consumed": self.consumed,
            "accepted": self.accepted,
            "rejected": self.rejected,
            "rejection_rate_pct": self.rejection_rate_pct,
            "bronze_version": self.bronze_version,
            "quarantine_version": self.quarantine_version,
            "rejection_reasons": self.rejection_reasons,
            "corruptions_caught": self.corruptions_caught,
        }


def build_consumer(settings: Settings) -> KafkaConsumer:
    return KafkaConsumer(
        settings.kafka.topic_raw,
        bootstrap_servers=settings.kafka.bootstrap_list,
        group_id=settings.kafka.consumer_group,
        auto_offset_reset="earliest",
        # Offsets are committed by hand once the Delta write lands, so an
        # interrupted batch is replayed instead of being lost.
        enable_auto_commit=False,
        # Pairs with the idempotent producer: never read a record that belongs
        # to a transaction that has not committed.
        isolation_level="read_committed",
        consumer_timeout_ms=settings.kafka.poll_timeout_ms,
        max_poll_records=200,
    )


def build_dlq_producer(settings: Settings) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=settings.kafka.bootstrap_list,
        key_serializer=lambda k: k.encode("utf-8") if k is not None else None,
        value_serializer=lambda v: json.dumps(v, ensure_ascii=False, default=str).encode("utf-8"),
        acks="all",
        enable_idempotence=True,
        retries=5,
        max_in_flight_requests_per_connection=1,
    )


def _headers_to_dict(headers: list[tuple[str, bytes]] | None) -> dict[str, str]:
    if not headers:
        return {}
    out: dict[str, str] = {}
    for key, value in headers:
        try:
            out[key] = value.decode("utf-8") if value is not None else ""
        except UnicodeDecodeError:
            out[key] = repr(value)
    return out


def _bronze_row(envelope: DocumentEnvelope, msg: Any, headers: dict[str, str], loaded_at: datetime) -> dict[str, Any]:
    return {
        "doc_id": envelope.doc_id,
        "version": envelope.version,
        "title": envelope.title,
        "department": envelope.department,
        "author_unit": envelope.author_unit,
        "doc_type": envelope.doc_type,
        "language": envelope.language,
        "effective_date": envelope.effective_date,
        "review_date": envelope.review_date,
        "page_count": envelope.page_count,
        "source_file": envelope.source_file,
        "source_format": headers.get("source_format", "unknown"),
        "content": envelope.content,
        "content_sha256": envelope.content_sha256,
        "ingested_at": envelope.ingested_at,
        "batch_id": headers.get("batch_id", "unknown"),
        "kafka_topic": msg.topic,
        "kafka_partition": msg.partition,
        "kafka_offset": msg.offset,
        "kafka_timestamp": datetime.fromtimestamp(msg.timestamp / 1000, tz=timezone.utc),
        "bronze_loaded_at": loaded_at,
    }


def consume_and_validate(
    *,
    settings: Settings | None = None,
    emitter: LineageEmitter | None = None,
    max_messages: int | None = None,
) -> ConsumeResult:
    """Drain the raw topic, validate, and route to Bronze or quarantine."""
    settings = settings or get_settings()
    emitter = emitter or LineageEmitter(settings)
    paths = settings.paths

    ds_raw = kafka_dataset(settings.kafka.topic_raw, settings.kafka.bootstrap_servers)
    ds_dlq = kafka_dataset(settings.kafka.topic_dlq, settings.kafka.bootstrap_servers)
    ds_bronze = delta_dataset(paths.bronze_documents, paths.data_root)
    ds_quarantine = delta_dataset(paths.quarantine_documents, paths.data_root)

    with emitter.stage(
        "ingest.consume_validate",
        description=(
            "Consume the raw document topic, validate each message against the "
            "DocumentEnvelope contract, append valid records to Bronze and route "
            "rejects to the dead-letter topic and quarantine table"
        ),
        inputs=[ds_raw],
        outputs=[ds_bronze, ds_quarantine, ds_dlq],
    ) as run:
        consumer = build_consumer(settings)
        dlq = build_dlq_producer(settings)

        accepted_rows: list[dict[str, Any]] = []
        quarantined: list[dict[str, Any]] = []
        reasons: dict[str, int] = {}
        corruptions: dict[str, int] = {}
        consumed = 0
        batch_id = "unknown"
        loaded_at = datetime.now(timezone.utc)

        try:
            for msg in consumer:
                consumed += 1
                headers = _headers_to_dict(msg.headers)
                batch_id = headers.get("batch_id", batch_id)
                injected = headers.get("injected_corruption")
                raw_bytes = msg.value or b""
                raw_text = raw_bytes.decode("utf-8", errors="replace")

                try:
                    envelope = validate_message(raw_bytes)
                except ValidationError as exc:
                    if is_json_decode_error(exc):
                        record = QuarantineRecord.from_decode_error(
                            exc=exc, raw_payload=raw_text, batch_id=batch_id,
                            topic=msg.topic, partition=msg.partition, offset=msg.offset,
                            key=msg.key.decode("utf-8") if msg.key else None,
                        )
                    else:
                        record = QuarantineRecord.from_validation_error(
                            error=exc, raw_payload=raw_text, batch_id=batch_id,
                            topic=msg.topic, partition=msg.partition, offset=msg.offset,
                            key=msg.key.decode("utf-8") if msg.key else None,
                        )

                    row = record.model_dump()
                    row["injected_corruption"] = injected
                    quarantined.append(row)

                    for f in record.error_fields.split(","):
                        reasons[f] = reasons.get(f, 0) + 1
                    if injected:
                        corruptions[injected] = corruptions.get(injected, 0) + 1

                    # Dead-letter topic carries the same reason as the table, so
                    # the producing team can subscribe rather than poll a lake.
                    dlq.send(settings.kafka.topic_dlq, key=record.quarantine_id, value=row)

                    log.warning(
                        "REJECTED %s:%d offset=%d stage=%s reason=%s",
                        msg.topic, msg.partition, msg.offset,
                        record.rejection_stage, record.rejection_reason[:160],
                    )
                    continue

                accepted_rows.append(_bronze_row(envelope, msg, headers, loaded_at))

                if max_messages and consumed >= max_messages:
                    break

            dlq.flush(timeout=60)

            # ---------------------------------------------------------------- write
            if accepted_rows:
                df = pd.DataFrame(accepted_rows)
                df["effective_date"] = pd.to_datetime(df["effective_date"]).dt.date
                df["review_date"] = pd.to_datetime(df["review_date"]).dt.date
                arrow = delta_io.to_arrow(df, BRONZE_DOCUMENTS)
                bronze_version = delta_io.append(paths.bronze_documents, arrow)
            else:
                bronze_version = (
                    delta_io.current_version(paths.bronze_documents)
                    if delta_io.table_exists(paths.bronze_documents) else None
                )

            if quarantined:
                qdf = pd.DataFrame(quarantined)
                qarrow = delta_io.to_arrow(qdf, QUARANTINE_DOCUMENTS)
                quarantine_version = delta_io.append(paths.quarantine_documents, qarrow)
            else:
                quarantine_version = (
                    delta_io.current_version(paths.quarantine_documents)
                    if delta_io.table_exists(paths.quarantine_documents) else None
                )

            # Only now is it safe to advance the offsets.
            consumer.commit()
        finally:
            consumer.close()
            dlq.close(timeout=30)

        run.set_schema(ds_bronze["name"], schema_fields(BRONZE_DOCUMENTS))
        run.set_schema(ds_quarantine["name"], schema_fields(QUARANTINE_DOCUMENTS))
        run.record(
            consumed=consumed,
            accepted=len(accepted_rows),
            rejected=len(quarantined),
        )

    result = ConsumeResult(
        batch_id=batch_id,
        consumed=consumed,
        accepted=len(accepted_rows),
        rejected=len(quarantined),
        bronze_version=bronze_version,
        quarantine_version=quarantine_version,
        rejection_reasons=dict(sorted(reasons.items(), key=lambda kv: -kv[1])),
        corruptions_caught=dict(sorted(corruptions.items())),
    )
    log.info(
        "consumed %d messages: %d accepted -> Bronze v%s, %d rejected -> quarantine v%s (%.1f%% rejected)",
        result.consumed, result.accepted, result.bronze_version,
        result.rejected, result.quarantine_version, result.rejection_rate_pct,
    )
    return result
