"""Data contracts enforced at the ingestion boundary.

`DocumentEnvelope` is the schema every message on `suka.documents.raw` must
satisfy. It is deliberately strict: Pydantic runs in `strict=True` mode so a
string is never silently coerced into an integer, and `extra="forbid"` so an
unexpected field is an error rather than something that quietly slips into
Bronze.

Anything that fails validation never reaches the lakehouse. It is turned into
a `QuarantineRecord`, published to the dead-letter topic and persisted to the
quarantine Delta table together with the reason it was rejected.
"""

from __future__ import annotations

import hashlib
import json
from datetime import date, datetime, timezone
from enum import Enum
from typing import Any, Literal

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    ValidationError,
    field_validator,
    model_validator,
)

# Business key: <FACULTY>-<CATEGORY>-<SEQUENCE>, e.g. "CCS-REG-014".
DOC_ID_PATTERN = r"^[A-Z]{2,4}-[A-Z]{2,6}-\d{3}$"
VERSION_PATTERN = r"^v\d+\.\d+$"
SHA256_PATTERN = r"^[0-9a-f]{64}$"

MIN_CONTENT_CHARS = 120


def sha256_text(text: str) -> str:
    """Canonical content checksum used across the whole pipeline."""
    return hashlib.sha256(text.encode("utf-8")).hexdigest()


class DocumentType(str, Enum):
    ACADEMIC_REGULATION = "academic_regulation"
    ADMISSION_POLICY = "admission_policy"
    STUDY_PLAN = "study_plan"
    COURSE_DESCRIPTION = "course_description"
    STUDENT_HANDBOOK = "student_handbook"
    SCHOLARSHIP_POLICY = "scholarship_policy"
    EXAM_REGULATION = "exam_regulation"
    GRADUATION_REQUIREMENT = "graduation_requirement"
    FAQ = "faq"


class DocumentEnvelope(BaseModel):
    """The contract for a single university document arriving from Kafka."""

    model_config = ConfigDict(
        strict=True,        # "12" is not an int; refuse silent coercion
        extra="forbid",     # unknown fields are a contract breach
        frozen=True,
        use_enum_values=True,
    )

    # --- identity -----------------------------------------------------------
    doc_id: str = Field(pattern=DOC_ID_PATTERN, description="Business key used for the Silver MERGE")
    version: str = Field(pattern=VERSION_PATTERN, description="Document revision, e.g. v2.1")

    # --- descriptive metadata ----------------------------------------------
    title: str = Field(min_length=5, max_length=300)
    department: str = Field(min_length=2, max_length=120)
    author_unit: str = Field(min_length=2, max_length=120)
    doc_type: DocumentType
    language: Literal["en", "ar"]

    # --- lifecycle ----------------------------------------------------------
    effective_date: date
    review_date: date | None = None

    # --- payload ------------------------------------------------------------
    page_count: int = Field(ge=1, le=2000)
    source_file: str = Field(min_length=3)
    content: str = Field(min_length=MIN_CONTENT_CHARS)
    content_sha256: str = Field(pattern=SHA256_PATTERN)

    # --- provenance ---------------------------------------------------------
    ingested_at: datetime

    @field_validator("department", "author_unit", "title")
    @classmethod
    def _no_blank_padding(cls, v: str) -> str:
        if v != v.strip():
            raise ValueError("must not have leading or trailing whitespace")
        return v

    @model_validator(mode="after")
    def _checksum_must_match_content(self) -> DocumentEnvelope:
        """Integrity check: the payload must be the payload the producer hashed.

        Catches truncation and corruption in transit, which a purely structural
        schema check would happily wave through.
        """
        actual = sha256_text(self.content)
        if actual != self.content_sha256:
            raise ValueError(
                f"content_sha256 mismatch: declared {self.content_sha256[:12]}... "
                f"but content hashes to {actual[:12]}..."
            )
        return self

    @model_validator(mode="after")
    def _review_date_after_effective_date(self) -> DocumentEnvelope:
        if self.review_date is not None and self.review_date <= self.effective_date:
            raise ValueError(
                f"review_date {self.review_date} must be later than effective_date {self.effective_date}"
            )
        return self

    def to_json(self) -> str:
        return self.model_dump_json()


class QuarantineRecord(BaseModel):
    """A rejected message, with the reason it was rejected.

    Persisted to the quarantine Delta table and published to the dead-letter
    topic so the producing team can see exactly what failed and why.
    """

    model_config = ConfigDict(extra="forbid")

    quarantine_id: str
    rejected_at: datetime
    batch_id: str

    # where it came from
    kafka_topic: str
    kafka_partition: int
    kafka_offset: int
    kafka_key: str | None

    # why it was rejected
    rejection_stage: Literal["json_decode", "schema_validation"]
    rejection_reason: str
    error_count: int
    error_fields: str            # comma-separated field paths
    error_details: str           # JSON array of per-error dicts

    # what was rejected
    raw_payload: str
    payload_sha256: str

    @classmethod
    def from_validation_error(
        cls,
        *,
        error: ValidationError,
        raw_payload: str,
        batch_id: str,
        topic: str,
        partition: int,
        offset: int,
        key: str | None,
    ) -> QuarantineRecord:
        errors = error.errors()
        details = [
            {
                "field": ".".join(str(p) for p in e.get("loc", ())) or "<root>",
                "message": e.get("msg", ""),
                "type": e.get("type", ""),
                "input": _truncate(repr(e.get("input", "")), 200),
            }
            for e in errors
        ]
        fields = sorted({d["field"] for d in details})
        summary = "; ".join(f"{d['field']}: {d['message']}" for d in details[:5])
        if len(details) > 5:
            summary += f"; (+{len(details) - 5} more)"

        return cls(
            quarantine_id=f"{topic}-{partition}-{offset}",
            rejected_at=datetime.now(timezone.utc),
            batch_id=batch_id,
            kafka_topic=topic,
            kafka_partition=partition,
            kafka_offset=offset,
            kafka_key=key,
            rejection_stage="schema_validation",
            rejection_reason=summary,
            error_count=len(details),
            error_fields=",".join(fields),
            error_details=json.dumps(details, ensure_ascii=False),
            raw_payload=_truncate(raw_payload, 20_000),
            payload_sha256=sha256_text(raw_payload),
        )

    @classmethod
    def from_decode_error(
        cls,
        *,
        exc: Exception,
        raw_payload: str,
        batch_id: str,
        topic: str,
        partition: int,
        offset: int,
        key: str | None,
    ) -> QuarantineRecord:
        detail = [{"field": "<payload>", "message": str(exc), "type": "json_decode_error", "input": _truncate(raw_payload, 200)}]
        return cls(
            quarantine_id=f"{topic}-{partition}-{offset}",
            rejected_at=datetime.now(timezone.utc),
            batch_id=batch_id,
            kafka_topic=topic,
            kafka_partition=partition,
            kafka_offset=offset,
            kafka_key=key,
            rejection_stage="json_decode",
            rejection_reason=f"payload is not valid JSON: {exc}",
            error_count=1,
            error_fields="<payload>",
            error_details=json.dumps(detail, ensure_ascii=False),
            raw_payload=_truncate(raw_payload, 20_000),
            payload_sha256=sha256_text(raw_payload),
        )


def validate_message(raw: bytes | str) -> DocumentEnvelope:
    """Validate a raw Kafka message body against the contract.

    Validation runs on the JSON bytes rather than on a pre-decoded dict. In
    strict mode Pydantic will not accept a `str` where a `date` is declared
    when validating Python objects, but it does accept an ISO-8601 string when
    validating JSON, because that is JSON's only representation of a date.
    Decoding first and validating second would therefore reject every
    well-formed document.

    Validating the bytes also keeps the strictness that matters: a JSON string
    where an integer is declared is still refused, so `"page_count": "12"` is a
    contract breach rather than a silent coercion.

    Raises `ValidationError` for both malformed JSON and contract violations;
    `is_json_decode_error` tells the two apart.
    """
    return DocumentEnvelope.model_validate_json(raw)


def is_json_decode_error(error: ValidationError) -> bool:
    """True when the payload was not parseable JSON at all."""
    return any(e.get("type", "").startswith("json_") for e in error.errors())


def _truncate(text: str, limit: int) -> str:
    return text if len(text) <= limit else text[:limit] + f"...<truncated {len(text) - limit} chars>"
