"""The data contract must reject exactly what the pipeline claims it rejects.

Each corruption the producer injects has a test here. If a contract clause is
ever loosened by accident, the corresponding test fails rather than the
malformed record quietly reaching Bronze.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone

import pytest
from pydantic import ValidationError

from suka.contracts import (
    DocumentEnvelope,
    QuarantineRecord,
    is_json_decode_error,
    sha256_text,
    validate_message,
)


def make_payload(**overrides) -> dict:
    content = (
        "Article 1: Scope. These regulations govern all undergraduate programmes "
        "of the College of Computing and Information Sciences at Najd University. "
        "They take effect on 1 September 2024 and are reviewed every three years."
    )
    payload = {
        "doc_id": "CCS-REG-001",
        "version": "v2.1",
        "title": "Undergraduate Academic Regulations",
        "department": "College of Computing and Information Sciences",
        "author_unit": "Vice Deanship for Academic Affairs",
        "doc_type": "academic_regulation",
        "language": "en",
        "effective_date": "2024-09-01",
        "review_date": "2027-09-01",
        "page_count": 12,
        "source_file": "CCS-REG-001.pdf",
        "content": content,
        "content_sha256": sha256_text(content),
        "ingested_at": datetime.now(timezone.utc).isoformat(),
    }
    payload.update(overrides)
    return payload


def as_bytes(payload: dict) -> bytes:
    return json.dumps(payload).encode("utf-8")


# --------------------------------------------------------------------------- happy path
def test_valid_payload_is_accepted():
    envelope = validate_message(as_bytes(make_payload()))
    assert envelope.doc_id == "CCS-REG-001"
    assert envelope.page_count == 12
    assert envelope.doc_type == "academic_regulation"


def test_review_date_may_be_absent():
    envelope = validate_message(as_bytes(make_payload(review_date=None)))
    assert envelope.review_date is None


# --------------------------------------------------------------------------- rejections
@pytest.mark.parametrize(
    ("overrides", "expected_field"),
    [
        ({"doc_id": "swe_plan_2024"}, "doc_id"),
        ({"doc_id": "TOOLONGPREFIX-REG-001"}, "doc_id"),
        ({"version": "2.1"}, "version"),
        ({"page_count": 0}, "page_count"),
        ({"page_count": 5000}, "page_count"),
        ({"doc_type": "lecture_timetable"}, "doc_type"),
        ({"language": "fr"}, "language"),
        ({"content": "See attached."}, "content"),
        ({"title": "xx"}, "title"),
        ({"department": "  padded  "}, "department"),
    ],
)
def test_contract_violations_are_rejected(overrides, expected_field):
    with pytest.raises(ValidationError) as exc:
        validate_message(as_bytes(make_payload(**overrides)))
    fields = {".".join(str(p) for p in e["loc"]) for e in exc.value.errors()}
    assert expected_field in fields


def test_strict_mode_refuses_string_where_int_declared():
    """The whole point of strict mode: "12" must not become 12."""
    with pytest.raises(ValidationError) as exc:
        validate_message(as_bytes(make_payload(page_count="12")))
    assert any(e["loc"] == ("page_count",) for e in exc.value.errors())


def test_missing_required_field_is_rejected():
    payload = make_payload()
    del payload["department"]
    with pytest.raises(ValidationError) as exc:
        validate_message(as_bytes(payload))
    assert any(e["loc"] == ("department",) for e in exc.value.errors())


def test_unexpected_extra_field_is_rejected():
    with pytest.raises(ValidationError) as exc:
        validate_message(as_bytes(make_payload(classification="internal-only")))
    assert any("classification" in str(e["loc"]) for e in exc.value.errors())


def test_checksum_mismatch_is_rejected():
    """Truncation in transit: the payload no longer hashes to its declared checksum.

    The truncated content is kept above `MIN_CONTENT_CHARS` on purpose. Pydantic
    runs field constraints before model validators, so a payload short enough to
    trip `min_length` would fail there and never reach the integrity check,
    testing the wrong thing.
    """
    payload = make_payload()
    payload["content"] = payload["content"][:-40]      # still comfortably over 120 chars
    assert len(payload["content"]) > 120

    with pytest.raises(ValidationError) as exc:
        validate_message(as_bytes(payload))
    assert "content_sha256 mismatch" in str(exc.value)


def test_review_date_before_effective_date_is_rejected():
    with pytest.raises(ValidationError) as exc:
        validate_message(as_bytes(make_payload(review_date="2019-01-01")))
    assert "must be later than effective_date" in str(exc.value)


# --------------------------------------------------------------------------- decode errors
def test_malformed_json_is_a_decode_error_not_a_schema_error():
    with pytest.raises(ValidationError) as exc:
        validate_message(b'{"doc_id": "CCS-REG-001", "title": "Truncated messag')
    assert is_json_decode_error(exc.value)


def test_schema_error_is_not_reported_as_a_decode_error():
    with pytest.raises(ValidationError) as exc:
        validate_message(as_bytes(make_payload(page_count=0)))
    assert not is_json_decode_error(exc.value)


# --------------------------------------------------------------------------- quarantine record
def test_quarantine_record_captures_the_reason():
    try:
        validate_message(as_bytes(make_payload(page_count=0, doc_type="nope")))
    except ValidationError as exc:
        record = QuarantineRecord.from_validation_error(
            error=exc,
            raw_payload='{"page_count": 0}',
            batch_id="batch-test",
            topic="suka.documents.raw",
            partition=1,
            offset=42,
            key="CCS-REG-001",
        )
    else:
        pytest.fail("expected a ValidationError")

    assert record.rejection_stage == "schema_validation"
    assert record.error_count == 2
    assert "page_count" in record.error_fields
    assert "doc_type" in record.error_fields
    assert record.quarantine_id == "suka.documents.raw-1-42"
    details = json.loads(record.error_details)
    assert {d["field"] for d in details} == {"page_count", "doc_type"}


def test_quarantine_record_from_decode_error():
    try:
        validate_message(b"not json at all")
    except ValidationError as exc:
        record = QuarantineRecord.from_decode_error(
            exc=exc,
            raw_payload="not json at all",
            batch_id="batch-test",
            topic="suka.documents.raw",
            partition=0,
            offset=7,
            key=None,
        )
    else:
        pytest.fail("expected a ValidationError")

    assert record.rejection_stage == "json_decode"
    assert record.error_fields == "<payload>"
    assert record.raw_payload == "not json at all"


# --------------------------------------------------------------------------- immutability
def test_envelope_is_frozen():
    envelope = validate_message(as_bytes(make_payload()))
    with pytest.raises(ValidationError):
        envelope.doc_id = "XXX-REG-001"


def test_sha256_is_stable():
    assert sha256_text("abc") == sha256_text("abc")
    assert len(sha256_text("abc")) == 64
    assert sha256_text("abc") != sha256_text("abd")


def test_document_envelope_round_trips_through_json():
    envelope = validate_message(as_bytes(make_payload()))
    again = DocumentEnvelope.model_validate_json(envelope.to_json())
    assert again == envelope
