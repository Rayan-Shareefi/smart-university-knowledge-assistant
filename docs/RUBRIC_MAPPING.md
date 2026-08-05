# Rubric mapping

Each capstone requirement, where it is implemented, and the evidence that it
works. Every claim here is reproducible with
`bash scripts/capture_evidence.sh`.

---

## 1. Ingestion — 20 points

> *Kafka producer and consumer with schema validation at the ingestion boundary
> (e.g. a Pydantic data contract). Malformed records routed to a quarantine
> zone or dead-letter topic with the rejection reason recorded.*

| Requirement | Implementation | Evidence |
|---|---|---|
| Real Kafka producer | [`ingestion/producer.py`](../src/suka/ingestion/producer.py) — `kafka-python` 2.3.2 against Apache Kafka 4.1.2 in KRaft mode, `acks=all`, `enable_idempotence=True`, keyed by `doc_id` | `evidence/logs/02_airflow_dag_run.log`, `evidence/logs/03_merge_update_batch.log` |
| Real Kafka consumer | [`ingestion/consumer.py`](../src/suka/ingestion/consumer.py) — manual offset commit after the Delta write, `isolation_level=read_committed` | `evidence/logs/03_merge_update_batch.log` |
| Schema validation at the boundary | [`contracts.py`](../src/suka/contracts.py) — Pydantic v2 `DocumentEnvelope` with `strict=True` and `extra="forbid"`, plus two model validators (checksum integrity, date ordering) | `tests/test_contracts.py` (24 tests) |
| Quarantine zone | `quarantine.documents` Delta table | `evidence/quarantine.md` |
| Dead-letter topic | `suka.documents.dlq` — rejects published there *as well as* to the table | `evidence/logs/03_merge_update_batch.log` |
| **Rejection reason recorded** | `rejection_reason`, `error_fields`, `error_count`, and `error_details` (JSON per-error detail), plus the original payload | `evidence/quarantine.md` |

### Beyond the minimum

The producer injects **ten distinct contract violations plus a malformed-JSON
payload**, one per clause of the contract, and every one is caught with a
specific reason:

| Injected corruption | Contract clause broken | Reason recorded |
|---|---|---|
| `doc_id_pattern` | `doc_id` regex | `String should match pattern '^[A-Z]{2,4}-[A-Z]{2,6}-\d{3}$'` |
| `version_pattern` | `version` regex | `String should match pattern '^v\d+\.\d+$'` |
| `page_count_wrong_type` | strict typing | `Input should be a valid integer` |
| `page_count_out_of_range` | `ge=1` | `Input should be greater than or equal to 1` |
| `unknown_doc_type` | enum membership | `Input should be 'academic_regulation', ...` |
| `checksum_mismatch` | integrity validator | `content_sha256 mismatch: declared ... but content hashes to ...` |
| `missing_required_field` | required field | `Field required` |
| `unexpected_extra_field` | `extra="forbid"` | `Extra inputs are not permitted` |
| `content_too_short` | `min_length` | `String should have at least 120 characters` |
| `review_date_before_effective` | date-ordering validator | `review_date ... must be later than effective_date ...` |
| `malformed_json` | not JSON at all | routed via the `json_decode` stage, not `schema_validation` |

The `rejection_stage` column distinguishes a payload that was not parseable
JSON from one that parsed but broke the contract.

---

## 2. Delta Lakehouse — 25 points

> *Bronze / Silver / Gold layers using Delta Lake, with a real MERGE (upsert)
> keyed on a business key, and demonstrated schema enforcement. Gold must be a
> genuine aggregate, not a copy of Silver.*

| Requirement | Implementation | Evidence |
|---|---|---|
| Real Delta Lake | `deltalake` 1.6.2 (delta-rs), explicitly credited by the rubric | `evidence/delta_history.md` shows the real transaction log |
| Bronze | [`lakehouse/schemas.py`](../src/suka/lakehouse/schemas.py) `BRONZE_DOCUMENTS`, append-only, carries topic/partition/offset/timestamp | `suka status` |
| Silver | [`lakehouse/silver.py`](../src/suka/lakehouse/silver.py), one row per `doc_id` | `evidence/silver_documents.md` |
| Gold | [`lakehouse/gold.py`](../src/suka/lakehouse/gold.py), four tables | `evidence/gold_tables.md` |
| **Real MERGE on a business key** | `DeltaTable.merge(predicate="s.doc_id = t.doc_id")` with `when_matched_update(...)` and `when_not_matched_insert_all()` | `evidence/delta_history.md`, `evidence/logs/03_merge_update_batch.log` |
| **Demonstrated schema enforcement** | [`demos.py`](../src/suka/demos.py) `demo_schema_enforcement` | `evidence/failure_path_demos.json` |
| **Gold is a genuine aggregate** | Every Gold table changes the grain | `evidence/gold_tables.md` |

### The MERGE is not a formality

The matched branch uses explicit column expressions rather than
`when_matched_update_all()`, because `update_all` cannot carry values forward
from the target:

```python
"first_seen_at":   "t.first_seen_at",       # preserved across revisions
"revision_count":  "t.revision_count + 1",  # incremented from the target
"last_updated_at": "s.last_updated_at",     # taken from the source
```

It is also guarded by `s.content_sha256 <> t.content_sha256`, which suppresses
no-op updates. This is directly observable:

- **Second identical run** (`evidence/logs/02b_idempotent_rerun.log`): Bronze
  grows 22 → 44 rows, while Silver reports
  `MERGE inserted 0 and updated 0 rows (22 source rows evaluated)` and stays at
  Delta version 0. Delta does not even create a new version.
- **Update batch:** 3 revisions + 2 new documents drives both branches at once,
  and `revision_count` becomes 2 for the revised documents while
  `first_seen_at` still shows the original ingestion.

### Schema enforcement, and its limit

`suka demo schema-enforcement` proves four things:

| Case | Result |
|---|---|
| A value that cannot be cast (`"not-an-integer"` into `int32`) | Refused: `Cast error: Cannot cast string 'not-an-integer' to value of Int32 type` |
| An undeclared extra column | Refused: `SchemaMismatchError: number of fields does not match: 22 vs 21` |
| A missing declared column | Refused: `SchemaMismatchError: number of fields does not match: 20 vs 21` |
| The table after the refused writes | Unchanged — a refused write is a refused transaction |

It also documents an honest limit found while building it: delta-rs **does**
accept a *castable* string such as `"12"` in an integer column, casting it
safely. Delta alone therefore cannot catch a producer that has started emitting
the wrong JSON type. That is exactly the job of the strict Pydantic contract at
the boundary, and the demo asserts both halves of the defence.

### Gold changes the grain

After the initial run plus the update batch, Silver holds 24 documents. Gold
holds:

| Table | Grain | Rows |
|---|---|---|
| `department_summary` | one row per department | 9 |
| `doc_type_summary` | one row per document type | 9 |
| `corpus_kpis` | one row per metric | 14 |
| `ingestion_quality` | one row per ingestion batch | 2 |

`ingestion_quality` joins the Bronze acceptance counts to the quarantine
rejection counts, which is the only place the two sides of the ingestion
boundary are brought back together.

---

## 3. RAG Pipeline — 25 points

> *Document chunking, embeddings, a vector store, hybrid search (dense vector +
> keyword/BM25, fused e.g. with Reciprocal Rank Fusion), and reranking
> (cross-encoder). Answers grounded in retrieved context with citations.*

| Requirement | Implementation | Evidence |
|---|---|---|
| Chunking | [`rag/chunking.py`](../src/suka/rag/chunking.py) — section-aware, heading-pathed, overlapping | `silver.document_chunks` Delta table |
| Embeddings | [`rag/embeddings.py`](../src/suka/rag/embeddings.py) — `all-MiniLM-L6-v2`, 384-dim, L2-normalised | `evidence/logs/03_merge_update_batch.log` |
| Vector store | [`rag/vector_store.py`](../src/suka/rag/vector_store.py) — **ChromaDB** persistent client, cosine space | `suka status` |
| **Hybrid search** | Dense (Chroma) + **BM25** (`rank-bm25`) in [`rag/lexical.py`](../src/suka/rag/lexical.py) | `suka ask --explain` |
| **Reciprocal Rank Fusion** | [`rag/hybrid.py`](../src/suka/rag/hybrid.py), `k=60` | `tests/test_rag_components.py` pins the formula |
| **Cross-encoder reranking** | `cross-encoder/ms-marco-MiniLM-L-6-v2` over the fused shortlist | `suka ask --explain` shows promotions and drops |
| **Grounded answers with citations** | [`rag/answer.py`](../src/suka/rag/answer.py) — every claim carries `[n]`, resolved to `doc_id`, version and clause | `evidence/rag_evaluation.json` |

### Measured, not asserted

[`rag/evaluation.py`](../src/suka/rag/evaluation.py) scores twelve questions
whose answers come from `corpus/CANONICAL_FACTS.md`:

| Metric | Result |
|---|---|
| Answer accuracy | **100%** (12/12) |
| Citation rate | **100%** |
| Expected-document recall | **100%** |

The stage **fails the pipeline below 75% accuracy**, so it is a gate rather
than a demo.

### The retrieval trace is inspectable

```
$ suka ask "How many credit hours is SWE 321?" --explain

  dense=50 bm25=50 fused=73 reranked=50 returned=5 (RRF k=60)
  CHUNK                  VIA          DENSE    BM25       RRF   RERANK
  SWE-CRS-001#0004       dense+bm25       7       2   0.03102     8.14
  ...
  promoted by reranker: SWE-PLN-001#0004
  dropped by reranker:  SWE-PLN-001#0000
```

### Grounding is enforced, not hoped for

The default answer provider is **extractive**: it builds the reply from
statements taken verbatim out of retrieved chunks, so it cannot state a fact
that is not in a source document. When the top cross-encoder score falls below
the relevance floor, it refuses rather than guessing. Setting
`SUKA_ANSWER_PROVIDER=anthropic` swaps in an LLM constrained to the same
context, which returns `NOT_IN_CONTEXT` when the passages do not contain the
answer.

---

## 4. Orchestration — 15 points

> *An Airflow DAG wiring every stage together with correct task dependencies,
> so a failed quality gate halts the pipeline before downstream stages run.*

| Requirement | Implementation | Evidence |
|---|---|---|
| Real Airflow | `apache-airflow` 2.11.2 | `evidence/logs/02_airflow_dag_run.log` |
| Every stage wired | [`dags/suka_pipeline_dag.py`](../dags/suka_pipeline_dag.py) — 15 tasks, starting from `build_corpus` so the DAG is self-sufficient on a fresh clone | DAG run log shows all 15 marked SUCCESS |
| Correct dependencies | Strict linear chain with gates interleaved between the stages they guard | DAG graph |
| **A failed gate halts the pipeline** | Gates exit non-zero → the task fails → the default `all_success` trigger rule means no downstream task is ever scheduled | `evidence/logs/08_airflow_gate_failure.log` — a real DAG run where the Silver gate fails and the run ends `state=failed` |

```
begin → produce_to_kafka → consume_and_validate → gate_bronze
      → build_silver → gate_silver
      → build_chunks → gate_chunks
      → build_gold → gate_gold
      → build_indexes → evaluate_rag → lineage_report → end
```

`lineage_report` uses `trigger_rule="all_done"` so the lineage summary still
exists for a failed run, which is when it is most needed.

The halting mechanism is Airflow's own dependency semantics. There is no custom
orchestrator class, no bespoke skip logic: `QualityGateFailed` propagates out
of the CLI as a non-zero exit code, and Airflow does the rest.

---

## 5. Quality Gate + Lineage — 15 points

> *Great Expectations checks that actually gate the pipeline, plus OpenLineage
> START / COMPLETE / FAIL events emitted per stage.*

| Requirement | Implementation | Evidence |
|---|---|---|
| Real Great Expectations | `great-expectations` 1.19.1, fluent API | `evidence/logs/03_merge_update_batch.log` |
| Checks that **actually gate** | [`quality/gate.py`](../src/suka/quality/gate.py) raises `QualityGateFailed` | `evidence/failure_path_demos.json` |
| Suites per layer | [`quality/expectations.py`](../src/suka/quality/expectations.py) — 12 Bronze, 13 Silver, 10 chunk, and 26 Gold expectations covering all four Gold tables (7 department, 8 doc-type, 5 KPI, 6 ingestion-quality) | gate output |
| Real OpenLineage | `openlineage-python` 1.52.0 | `data/lineage/events.jsonl` |
| **START / COMPLETE / FAIL per stage** | [`lineage.py`](../src/suka/lineage.py) context manager | `evidence/lineage_report.txt` |

### The gates assert the previous stage's guarantee

They are not generic null checks. The Silver suite's
`ExpectColumnValuesToBeUnique(column="doc_id")` **is** the assertion that the
MERGE upserted rather than appended. `suka demo gate-failure` corrupts a copy
of Silver with duplicate `doc_id` values and shows the gate catching it:

```
[FAIL] demo_gate_silver_duplicated_doc_id: 12/13 expectations met on 26 rows
  FAILED expect_column_values_to_be_unique column=doc_id unexpected=4
QualityGateFailed raised → Airflow task fails → downstream tasks unrun
```

### The DAG genuinely halts

`evidence/logs/08_airflow_gate_failure.log` is a real Airflow run against a
Silver table deliberately corrupted with a duplicate `doc_id`, injected by
`suka inject-fault duplicate-doc-id`. That appends a real duplicate row; it does
not mock a gate result.

The log records `gate_silver` as FAILED, then lists every task after it under
`unrunnable tasks` — they were never scheduled, so they have no state at all.
The run itself finishes `state=failed`.

```
Marking task as FAILED. ... task_id=gate_silver
No tasks to run. unrunnable tasks: {... build_chunks ... gate_chunks ...
    build_gold ... gate_gold ... build_indexes ... evaluate_rag ...}
DagRun Finished: ... state=failed
```

The chunk table was never rebuilt, the vector store was never re-indexed, and
the assistant could not have begun answering from the corrupted table.

That is Airflow's default `all_success` trigger rule doing the work, not logic
of ours. A scheduler-backed run reports the same tasks as `upstream_failed`;
`airflow dags test`, which is what the captured log uses, simply never creates
them.

### Lineage carries the quality results

Gate results are attached to the OpenLineage event as a
`dataQualityAssertions` facet **before** the raise, and the FAIL emit sends the
same schema and quality facets the COMPLETE emit does. A gate that only
reported its findings when it passed would be useless for debugging the run
that actually broke.

Output datasets also carry a `schema` facet listing their columns and types.

`suka demo lineage-failure` proves the FAIL path:

```
emitted START -> FAIL (expected START -> FAIL)
error_message: ValueError: deliberate failure to demonstrate the FAIL lineage event
```

### Transport

Defaults to the file transport (newline-delimited JSON at
`data/lineage/events.jsonl`). Setting `OPENLINEAGE_URL` switches to HTTP for a
Marquez server with no other change.
[`lineage_report.py`](../src/suka/lineage_report.py) replays the events into a
run table and a Mermaid graph, deriving everything from what a Marquez server
would also have received.

---

## GitHub and documentation requirements

| Requirement | Where |
|---|---|
| Clear, comprehensive project description | [README.md](../README.md) — problem, scope, worked example on the landing page |
| Professional README | Prerequisites, setup, two ways to run, expected output per stage |
| Proper technical documentation | [ARCHITECTURE.md](ARCHITECTURE.md), this file, [RUNBOOK.md](RUNBOOK.md) |
| Good Git practice | Incremental commits, each explaining the reasoning; `.gitignore` excludes secrets and generated artefacts; `.gitattributes` normalises line endings |
| Training program attribution | [README.md](../README.md#training-program-attribution) — program, academy, delivery, trainer |
| Link to SDAIA Academy | <https://github.com/SDAIAAcademy>, referenced in the README |

---

## Reproducing all of it

```bash
bash scripts/setup_toolchain.sh      # uv, JDK, Kafka - no root needed
bash scripts/setup_python_envs.sh    # both virtual environments
bash scripts/capture_evidence.sh     # clean slate, full run, all evidence
```

Roughly five minutes end to end.
