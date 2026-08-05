# Architecture

How SUKA is put together, and why each piece is the way it is.

---

## 1. Data flow

```mermaid
graph LR
    subgraph "1. Ingestion boundary"
        A["corpus/source/*.md"] -->|render| B["data/raw_documents/<br/>pdf, docx, md"]
        B -->|"pypdf / python-docx"| C["DocumentEnvelope<br/>payload"]
        C -->|"kafka-python producer"| D[["suka.documents.raw"]]
        D -->|consumer| E{"Pydantic<br/>strict validation"}
        E -->|reject| F[["suka.documents.dlq"]]
        E -->|reject| G[("quarantine.documents")]
        E -->|accept| H[("bronze.documents")]
    end

    subgraph "2. Lakehouse"
        H -->|"clean + dedupe + MERGE"| I[("silver.documents")]
        I -->|"section-aware split"| J[("silver.document_chunks")]
        I --> K[("gold.department_summary")]
        I --> L[("gold.doc_type_summary")]
        I --> M[("gold.corpus_kpis")]
        H --> N[("gold.ingestion_quality")]
        G --> N
    end

    subgraph "3. Retrieval"
        J -->|embed| O[("ChromaDB")]
        J -->|tokenise| P[("BM25")]
        O --> Q["RRF fusion"]
        P --> Q
        Q --> R["cross-encoder rerank"]
        R --> S["grounded answer<br/>with citations"]
    end
```

---

## 2. The ingestion boundary

### The contract

`DocumentEnvelope` in [`src/suka/contracts.py`](../src/suka/contracts.py) is the
schema every message must satisfy. Two configuration choices do most of the
work:

- **`strict=True`** — a JSON string is never coerced into an integer. Without
  it, `"page_count": "12"` would quietly become `12` and the pipeline would
  never learn that a producer is emitting the wrong type.
- **`extra="forbid"`** — an unexpected field is a contract breach, not
  something that silently rides along into Bronze.

Beyond structure, two model validators check things a schema cannot:

| Validator | Catches |
|---|---|
| `_checksum_must_match_content` | Truncation or corruption in transit. The declared `content_sha256` is recomputed from the payload; a mismatch means what arrived is not what was sent. |
| `_review_date_after_effective_date` | A document whose review date precedes the date it takes effect, which is a data-entry error no type system would flag. |

### Why validation runs on bytes, not on a dict

`validate_message()` calls `model_validate_json()` on the raw Kafka value
rather than decoding to a dict first. In strict mode Pydantic will not accept a
`str` where a `date` is declared when validating Python objects, but it does
accept ISO-8601 when validating JSON, because that is JSON's only
representation of a date. Decoding first and validating second would reject
every well-formed document.

Validating the bytes keeps the strictness that matters: a JSON *string* where
an integer is declared is still refused.

### Routing rejects

A rejected message goes to **two** places, deliberately:

- the **dead-letter topic**, so the producing team can subscribe and react;
- the **quarantine Delta table**, so rejects are queryable, joinable against
  Bronze, and aggregated into `gold.ingestion_quality`.

Both carry `rejection_reason`, the failing field paths, the per-error detail as
JSON, and the original payload.

### Delivery guarantees

| Setting | Value | Why |
|---|---|---|
| `acks` | `all` | The write is acknowledged only once replicated. |
| `enable_idempotence` | `True` | The broker de-duplicates retries by sequence number, so a retry after a network timeout cannot double-write a document. |
| `max_in_flight_requests_per_connection` | `1` | `kafka-python` only guarantees idempotence with a single in-flight request and refuses to start otherwise. The Java client relaxes this to 5 because it can reorder on retry; this one cannot. |
| `enable_auto_commit` | `False` | Offsets are committed by hand **after** the Delta write lands, so an interrupted batch replays rather than vanishing. |
| `isolation_level` | `read_committed` | Never read a record belonging to an uncommitted transaction. |

Messages are keyed by `doc_id`, so every revision of a document lands on the
same partition and is therefore consumed in order.

---

## 3. The lakehouse

### Why `deltalake` (delta-rs) rather than `pyspark` + `delta-spark`

The rubric permits either. delta-rs was chosen because:

- **No JVM.** The same code runs on the Windows host and inside WSL. There is
  no Spark session to configure, no `SPARK_HOME`, no Java version matrix.
- **Startup time.** The pipeline runs as a sequence of short Airflow tasks. A
  Spark session costs tens of seconds per task; delta-rs costs milliseconds.
- **Nothing is given up.** ACID commits, `MERGE`, schema enforcement, time
  travel and `OPTIMIZE` are all first-class delta-rs operations.

### Explicit schemas

Every table has a declared Arrow schema in
[`src/suka/lakehouse/schemas.py`](../src/suka/lakehouse/schemas.py).

This is what makes schema enforcement *real*. If tables were created by
inferring types from whichever DataFrame was written first, a column that
arrived as an integer on Monday and a string on Tuesday would either be
silently widened or would fail for accidental reasons. With a declared schema,
Delta refuses the write itself.

`delta_io.append()` deliberately does **not** pass `schema_mode="merge"`.
Passing it would let a drifting producer silently add columns to Bronze, which
is exactly the failure this project has to demonstrate being caught.

### The layers

| Layer | Grain | Write mode | Purpose |
|---|---|---|---|
| `bronze.documents` | one row per accepted Kafka message | append | The audit record. Includes topic, partition, offset and timestamp, so any row can be traced to the exact message that produced it. No cleaning is applied. |
| `quarantine.documents` | one row per rejected message | append | Every reject with its reason and payload. |
| `silver.documents` | one row per document | **MERGE** on `doc_id` | Cleaned, deduplicated, with derived fields and merge-maintained history. |
| `silver.document_chunks` | one row per chunk | overwrite | A pure function of Silver, so it is rebuilt rather than merged. |
| `gold.*` | department / type / metric / batch | overwrite | Genuine aggregates. |

### The MERGE

```python
DeltaTable(path).merge(
    source=arrow_table,
    predicate="s.doc_id = t.doc_id",
    source_alias="s", target_alias="t",
).when_matched_update(
    updates=UPDATE_COLUMNS,
    predicate="s.content_sha256 <> t.content_sha256",
).when_not_matched_insert_all().execute()
```

Two details matter.

**`when_matched_update` with explicit expressions, not `update_all`.** The
update map carries `first_seen_at` forward from the *target* and increments
`revision_count` from the target:

```python
"first_seen_at":   "t.first_seen_at",       # preserved
"revision_count":  "t.revision_count + 1",  # incremented
"last_updated_at": "s.last_updated_at",     # taken from the source
```

`when_matched_update_all()` cannot express this: it would overwrite both from
the source, and Silver would lose all knowledge of a document's history.

**The change predicate.** `s.content_sha256 <> t.content_sha256` suppresses
no-op updates. Re-running the pipeline over an unchanged corpus therefore
updates nothing and Delta does not even create a new table version. This is
what makes the stage safely re-runnable from Airflow, and it is observable: a
second identical run reports `MERGE inserted 0 and updated 0 rows (22 source
rows evaluated)` while Bronze grows from 22 rows to 44.

### Why Gold is not a copy of Silver

Every Gold table changes the grain:

| Table | Grain | Example columns |
|---|---|---|
| `department_summary` | one row per department | `document_count`, `total_pages`, `avg_words_per_document`, `total_chunks`, `documents_revised` |
| `doc_type_summary` | one row per document type | `distinct_departments`, `avg_chunks_per_document`, `share_of_corpus_pct` |
| `corpus_kpis` | one row per metric | `metric`, `value`, `unit` |
| `ingestion_quality` | one row per ingestion batch | `accepted_records`, `rejected_records`, `rejection_rate_pct`, `top_rejection_field` |

`ingestion_quality` is the one an operations team would actually watch: it is
the only place where the accepted and rejected sides of the ingestion boundary
are brought back together.

---

## 4. Document parsing

Three formats, three genuinely different extraction paths, all normalised to
one structural form (Markdown headings) before chunking.

### PDF: structure from font size

`extract_text()` alone returns a flat wall of text in which a heading is
indistinguishable from a sentence. Everything downstream then degrades: the
chunker cannot split on sections, so it falls back to blind character windows
that cut mid-sentence, and each chunk loses the heading that says what it is
about.

The information is in the PDF, just not in the text stream. pypdf's
`visitor_text` callback exposes the font and size of every fragment, so:

1. the **body size** is taken as the size carrying the most *characters* (not
   the most fragments, so a run of short headings cannot outvote the prose);
2. anything set meaningfully larger, and bold, becomes a heading, with the
   level inferred from how much larger;
3. anything set *smaller* than the body is running-head and page-number
   furniture, and is dropped;
4. a vertical gap noticeably larger than the line leading is a paragraph break.

The effect is large. Before this, all nine chunks of the course-descriptions
document had the section path `Preamble` and boundaries fell mid-word. After,
each course is its own chunk with the path
`Software Engineering Core Course Descriptions > Course descriptions > SWE 321 Software Architecture and Design`.

### DOCX: structure from paragraph styles

DOCX records heading level in the paragraph style, so structure is recovered
exactly rather than inferred. The extractor walks `document.element.body`
rather than `document.paragraphs`, because iterating paragraphs and tables as
separate collections moves every table to the end of the text and detaches each
figure from the prose that introduces it.

### Markdown

Read directly; headings are already explicit.

---

## 5. Retrieval

### Chunking

Section-aware, not a fixed window. University regulations are written as
numbered articles, and an answer to *"what is the minimum attendance
requirement"* is worth far more when the retrieved chunk is a whole clause than
when it is 900 characters straddling two.

Each chunk is prefixed with its heading path. Splitting at headings moves the
identifying words out of the body: the chunk under *"SWE 321 Software
Architecture and Design"* reads `Credit hours: 3 | Prerequisites: ...`, which
contains nothing a search for SWE 321 could match. Carrying the heading into
the text fixes retrieval for both legs and makes a quoted chunk meaningful on
its own.

Consecutive chunks overlap by `chunk_overlap` characters so a fact near a
boundary stays retrievable from either side.

### Three stages, each fixing the one before

**1. Two independent retrievers.** The bi-encoder finds paraphrase. BM25 finds
literal tokens, which is what half these questions are made of: course codes
(`SWE 321`), document codes (`CCS-REG-001`), thresholds (`75%`). A dense-only
retriever will happily return a chunk that is semantically "about" the same
thing but concerns a different course.

**2. Reciprocal Rank Fusion.** The two produce scores on incomparable scales; a
cosine similarity of 0.71 and a BM25 score of 14.3 cannot be added. RRF
discards magnitudes and fuses on rank alone:

```
score(d) = Σ  1 / (k + rank_i(d))          k = 60
```

The constant damps the influence of the very top ranks, so a document both
retrievers merely like can outrank one that a single retriever loves. That is
the behaviour that makes fusion worth doing.

**3. Cross-encoder reranking.** RRF still only knows about rank agreement, not
about whether a chunk answers the question. The cross-encoder reads the query
and the chunk *together* and scores the pair directly. It is far too slow to
run over the corpus, so it runs last, over the fused shortlist only.

The `--explain` flag prints exactly this: which leg found each chunk, its rank
in each, the fused score, the rerank score, and what the reranker promoted or
dropped.

### Answering

Two providers, both obeying the same two rules: cite every claim, and refuse
when nothing relevant was retrieved.

- **`extractive`** (default) builds the answer from statements taken verbatim
  out of retrieved chunks. It cannot hallucinate, because it never writes a
  word that is not already in a source document, and it needs no API key, so
  the pipeline runs end to end offline.
- **`anthropic`** sends the retrieved context to Claude with instructions to
  answer only from it. Fluent prose; requires a key.

Statement selection uses **inverse document frequency over the retrieved
statements** rather than raw term overlap, and normalises by statement length.
Both matter: without IDF, `credit` and `hours` count as much as `321`, so a
study-plan row listing a dozen courses beats the one statement that defines the
course asked about. Without length normalisation, long sentences win simply by
containing more of the query somewhere.

---

## 6. Quality gates

Each suite asserts the guarantee the *previous* stage was supposed to provide.
The clearest case is Silver:

```python
gxe.ExpectColumnValuesToBeUnique(column="doc_id")
```

That is the assertion that the MERGE upserted rather than appended. If the
merge predicate were wrong, Silver would grow a second row for a revised
document, and this expectation is what stops the duplicate reaching the vector
store and returning two copies of every answer.

**A gate is only a gate if failing it prevents the next stage running.** The
runner raises `QualityGateFailed`. The stage is a separate Airflow task, so the
exception becomes a failed task, and the default `all_success` trigger rule
means no downstream task is ever scheduled. `airflow dags test` records them as
`unrunnable tasks`; a scheduler-backed run marks them `upstream_failed`. Either
way they do not run, and the DAG run itself ends `state=failed`. No custom
orchestration logic is involved.

Results are attached to the lineage event **before** the raise, and the FAIL
emit sends the same schema and `dataQualityAssertions` facets the COMPLETE emit
does. A gate that only reported its findings when it passed would be useless
for debugging the run that actually broke.

This was wrong at first, and the project's own evidence exposed it: the FAIL
branch was emitting only the error facet, so `lineage_report.txt` showed
expectation counts for every gate that passed and a bare `-` for the one that
failed. The exact case the design argued for was the case with no data.

Suites are passed as **factories** rather than instances, because from Great
Expectations 1.x, `suite.add_expectation()` reaches for the active project's
expectations store and raises `DataContextRequiredError` if no context exists
yet.

---

## 7. Lineage

Every stage runs inside `emitter.stage(...)`, which emits:

| Event | When |
|---|---|
| `START` | before the stage reads anything |
| `COMPLETE` | after it has written its outputs |
| `FAIL` | from the exception handler, with an `errorMessage` facet carrying the message and stack trace |

Events carry the datasets read and written, a `schema` facet describing output
columns, and, for gated stages, a `dataQualityAssertions` facet holding the
individual expectation results.

Emission failures are logged and swallowed. Observability must not be able to
take the pipeline down.

**Transport** defaults to `file`, appending newline-delimited JSON to
`data/lineage/events.jsonl`. Setting `OPENLINEAGE_URL` switches to HTTP for a
Marquez server; nothing else changes.
[`src/suka/lineage_report.py`](../src/suka/lineage_report.py) replays the file
into a run summary and a Mermaid dataset graph, deriving everything from what a
Marquez server would also have received.

---

## 8. Orchestration

```
begin -> produce -> consume -> gate_bronze -> build_silver -> gate_silver
      -> build_chunks -> gate_chunks -> build_gold -> gate_gold
      -> build_indexes -> evaluate_rag -> lineage_report -> end
```

`lineage_report` uses `trigger_rule="all_done"` so the lineage summary is still
produced for a failed run, which is exactly when someone needs to read it.

### Why two virtual environments

Apache Airflow pins a large, conservative dependency set through its official
constraints file. The pipeline needs `torch`, `chromadb` and
`sentence-transformers`. The two cannot be co-resolved.

So Airflow lives in `~/.venvs/suka-airflow` and the pipeline in
`~/.venvs/suka`, and DAG tasks shell out through `BashOperator`. This has a
second benefit: the scheduler parses the DAG file constantly, and it must not
be made to import `torch` to do so. The DAG file imports nothing from `suka`
at all.

Both environments live on the Linux filesystem rather than under the repo,
which may sit on a Windows drive mounted through drvfs, where a virtual
environment of tens of thousands of small files is slow and SQLite locking is
unreliable.

---

## 9. Configuration

All settings flow through [`src/suka/config.py`](../src/suka/config.py), read
from the environment with working defaults, so the pipeline runs out of the box
but can be repointed at a different broker, data root or LLM without touching
code. See [`.env.example`](../.env.example).

---

## 10. Known limitations

- **Single-node everything.** One Kafka broker, `SequentialExecutor` in
  Airflow, one Chroma instance. Fine for a capstone; a production deployment
  would need replication factor > 1 and a real Airflow executor.
- **The corpus is English.** The contract accepts `ar`, but
  `all-MiniLM-L6-v2` and `ms-marco-MiniLM-L-6-v2` are English models. Arabic
  would need multilingual replacements, which is a configuration change
  (`SUKA_EMBEDDING_MODEL`, `SUKA_RERANKER_MODEL`) rather than a code change.
- **Chunks are rebuilt wholesale.** Fine at this corpus size; a corpus of
  hundreds of thousands of documents would want incremental re-chunking keyed
  on `content_sha256`.
- **Page counts for DOCX and Markdown are estimated** from character count,
  because neither format has a page model until it is laid out. PDF page counts
  are exact.
