# Quarantine zone

Every message that failed the `DocumentEnvelope` contract, with the reason.
These records never reached Bronze.


## Summary

- **12** records quarantined
- **1** ingestion batch(es)
- **2** distinct rejection stages
- **9** distinct failing field combinations



## Rejections by injected corruption

Each row is one clause of the data contract, deliberately violated by the producer and caught by the consumer.

| injected_corruption | rejection_stage | records | example_reason |
|---|---|---|---|
| checksum_mismatch | schema_validation | 1 | <root>: Value error, content_sha256 mismatch: declared d4a493b2624a... but content hash... |
| content_too_short | schema_validation | 1 | content: String should have at least 120 characters |
| doc_id_pattern | schema_validation | 2 | doc_id: String should match pattern '^[A-Z]{2,4}-[A-Z]{2,6}-\d{3}$' |
| malformed_json | json_decode | 1 | payload is not valid JSON: 1 validation error for DocumentEnvelope
  Invalid JSON: EOF ... |
| missing_required_field | schema_validation | 1 | department: Field required |
| page_count_out_of_range | schema_validation | 1 | page_count: Input should be greater than or equal to 1 |
| page_count_wrong_type | schema_validation | 1 | page_count: Input should be a valid integer |
| review_date_before_effective | schema_validation | 1 | <root>: Value error, review_date 2019-01-01 must be later than effective_date 2024-09-01 |
| unexpected_extra_field | schema_validation | 1 | classification: Extra inputs are not permitted |
| unknown_doc_type | schema_validation | 1 | doc_type: Input should be 'academic_regulation', 'admission_policy', 'study_plan', 'cou... |
| version_pattern | schema_validation | 1 | version: String should match pattern '^v\d+\.\d+$' |



## Every quarantined record

| quarantine_id | kafka_partition | kafka_offset | rejection_stage | error_fields | rejection_reason |
|---|---|---|---|---|---|
| suka.documents.raw-0-26 | 0 | 26 | schema_validation | doc_id | doc_id: String should match pattern '^[A-Z]{2,4}-[A-Z]{2,6}-\d{3}$' |
| suka.documents.raw-0-30 | 0 | 30 | schema_validation | <root> | <root>: Value error, content_sha256 mismatch: declared d4a493b2624a... but co... |
| suka.documents.raw-0-32 | 0 | 32 | schema_validation | classification | classification: Extra inputs are not permitted |
| suka.documents.raw-0-34 | 0 | 34 | schema_validation | version | version: String should match pattern '^v\d+\.\d+$' |
| suka.documents.raw-1-26 | 1 | 26 | schema_validation | page_count | page_count: Input should be a valid integer |
| suka.documents.raw-1-29 | 1 | 29 | schema_validation | page_count | page_count: Input should be greater than or equal to 1 |
| suka.documents.raw-1-34 | 1 | 34 | schema_validation | content | content: String should have at least 120 characters |
| suka.documents.raw-1-35 | 1 | 35 | json_decode | <payload> | payload is not valid JSON: 1 validation error for DocumentEnvelope
  Invalid ... |
| suka.documents.raw-2-25 | 2 | 25 | schema_validation | doc_type | doc_type: Input should be 'academic_regulation', 'admission_policy', 'study_p... |
| suka.documents.raw-2-28 | 2 | 28 | schema_validation | department | department: Field required |
| suka.documents.raw-2-31 | 2 | 31 | schema_validation | <root> | <root>: Value error, review_date 2019-01-01 must be later than effective_date... |
| suka.documents.raw-2-34 | 2 | 34 | schema_validation | doc_id | doc_id: String should match pattern '^[A-Z]{2,4}-[A-Z]{2,6}-\d{3}$' |



## Example: full error detail

Record `suka.documents.raw-0-26` from batch `batch-20260805T214947Z-f1a7ae`:

```json
[
  {
    "field": "doc_id",
    "message": "String should match pattern '^[A-Z]{2,4}-[A-Z]{2,6}-\\d{3}$'",
    "type": "string_pattern_mismatch",
    "input": "'swe_plan_2024'"
  }
]
```


