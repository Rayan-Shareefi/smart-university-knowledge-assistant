# Smart University Knowledge Assistant (SUKA)

An end-to-end modern data-engineering pipeline that turns a pile of university
documents into a question-answering assistant whose answers are **grounded in,
and cite, the source regulations**.

> Capstone project for **Modern Data Engineering for AI Systems**
> SDAIA Academy, delivered via Learning Space | 5-day capstone | Trainer: Mohammed Albeladi
> Reference: [github.com/SDAIAAcademy](https://github.com/SDAIAAcademy)

---

## The problem

A university publishes hundreds of documents: academic regulations, admission
policies, study plans, course catalogues, scholarship rules, student handbooks.
They live in PDFs and Word files across a dozen deanships, they are revised
every year, and no two of them are laid out the same way.

When a student asks *"what is the minimum attendance requirement?"* or *"how
many credit hours is SWE 321?"*, somebody has to go and find the answer in the
right version of the right document. A general-purpose chatbot is worse than
useless here, because it will confidently invent a plausible number.

**SUKA** is the data platform that fixes that. It ingests those documents
through a governed pipeline, refuses the ones that fail their data contract,
maintains a clean lakehouse of exactly one row per current document, and serves
answers that quote the actual regulation and name the document, version and
clause they came from.

### What it does, concretely

```
Q: What is the weight of the final examination in the course grade?

2.1 The final mark in every undergraduate course is composed as follows.
| Component | Weight | Coursework | 30% | Midterm examination | 30% |
Final examination | 40% | Total | 100% [1]

Sources:
  [1] CCS-EXM-001 v2.0 | Examination and Assessment Regulations |
      Examination and Assessment Regulations > Article 2: Components of Assessment
```

If the corpus does not contain the answer, it says so rather than guessing.

---

## Architecture

```mermaid
graph TB
    subgraph SRC["Source documents"]
        PDF["PDF<br/>10 documents"]
        DOCX["DOCX<br/>8 documents"]
        MD["Markdown<br/>4 documents"]
    end

    subgraph ING["Ingestion boundary"]
        PROD["Kafka producer<br/>kafka-python"]
        TOPIC[["suka.documents.raw<br/>3 partitions"]]
        VAL{"Pydantic contract<br/>strict, extra=forbid"}
        DLQ[["suka.documents.dlq"]]
        QUAR[("Delta: quarantine<br/>with rejection reason")]
    end

    subgraph LAKE["Delta lakehouse"]
        BRONZE[("Bronze<br/>append-only, as-arrived")]
        SILVER[("Silver<br/>MERGE upsert on doc_id")]
        CHUNKS[("Silver chunks<br/>section-aware")]
        GOLD[("Gold<br/>4 aggregate tables")]
    end

    subgraph RAG["Retrieval"]
        CHROMA[("ChromaDB<br/>384-dim vectors")]
        BM25[("BM25 index")]
        RRF["Reciprocal Rank Fusion<br/>k=60"]
        RERANK["Cross-encoder rerank<br/>ms-marco-MiniLM-L-6-v2"]
        ANS["Grounded answer<br/>+ citations"]
    end

    PDF --> PROD
    DOCX --> PROD
    MD --> PROD
    PROD --> TOPIC --> VAL
    VAL -->|invalid| DLQ
    VAL -->|invalid| QUAR
    VAL -->|valid| BRONZE
    BRONZE --> SILVER --> CHUNKS --> GOLD
    QUAR --> GOLD
    CHUNKS --> CHROMA
    CHUNKS --> BM25
    CHROMA --> RRF
    BM25 --> RRF
    RRF --> RERANK --> ANS

    GATE1{{"GE gate"}} -.->|halts run| SILVER
    BRONZE -.-> GATE1
    GATE2{{"GE gate"}} -.->|halts run| CHUNKS
    SILVER -.-> GATE2
```

Every stage is orchestrated by an **Airflow DAG**, gated by **Great
Expectations**, and traced by **OpenLineage** START / COMPLETE / FAIL events.

Full detail: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md).

---

## How the capstone rubric is satisfied

| # | Deliverable | Where it lives | What proves it |
|---|---|---|---|
| 1 | **Ingestion** (20) | [`src/suka/ingestion/`](src/suka/ingestion/) | Real `kafka-python` producer and consumer against an Apache Kafka 4.1 broker. A `strict=True`, `extra="forbid"` Pydantic contract validates at the boundary. Rejects go to **both** the DLQ topic and a quarantine Delta table with the reason recorded. The producer injects **10 distinct corruptions plus malformed JSON**, and every one is caught. |
| 2 | **Delta Lakehouse** (25) | [`src/suka/lakehouse/`](src/suka/lakehouse/) | Bronze / Silver / Gold as real Delta tables via `deltalake` (delta-rs). Silver is maintained by a **real MERGE keyed on `doc_id`** that carries `first_seen_at` forward and increments `revision_count`. Schema enforcement is demonstrated refusing three kinds of bad write. Gold changes the grain: per department, per document type, per metric, per ingestion batch. |
| 3 | **RAG Pipeline** (25) | [`src/suka/rag/`](src/suka/rag/) | Section-aware chunking, sentence-transformer embeddings, **ChromaDB** vector store, **hybrid search** (dense + BM25) fused with **Reciprocal Rank Fusion (k=60)**, then **cross-encoder reranking**. Answers are grounded and cite `doc_id`, version and clause. Scored against a gold-standard question set. |
| 4 | **Orchestration** (15) | [`dags/suka_pipeline_dag.py`](dags/suka_pipeline_dag.py) | An `apache-airflow` 2.11 DAG wiring all 14 tasks. Gates are their own tasks that exit non-zero, so Airflow's default `all_success` trigger rule leaves everything downstream **unrun**. |
| 5 | **Quality + Lineage** (15) | [`src/suka/quality/`](src/suka/quality/), [`src/suka/lineage.py`](src/suka/lineage.py) | `great-expectations` 1.19 suites that **raise** and halt the pipeline, plus `openlineage-python` START / COMPLETE / FAIL events per stage carrying schema and `dataQualityAssertions` facets. |

**Proving the failure paths** (rubric: *"prove the failure paths, not just the
happy path"*) is a first-class command:

```bash
python -m suka.cli demo
```

It shows Delta refusing a badly typed write, a corrupted Silver table failing
its gate and raising, and a deliberately failing stage emitting `START -> FAIL`.

Detailed evidence: [docs/RUBRIC_MAPPING.md](docs/RUBRIC_MAPPING.md).

---

## Technology

Every component is the **real library**, not a stand-in.

| Concern | Choice | Version |
|---|---|---|
| Message broker | Apache Kafka (KRaft, no ZooKeeper) | 4.1.2 |
| Kafka client | `kafka-python` | 2.3.2 |
| Data contract | `pydantic` (strict mode) | 2.13 |
| Lakehouse | `deltalake` (delta-rs) | 1.6.2 |
| Columnar engine | `pyarrow` / `pandas` | 21.0 / 2.3 |
| Vector store | `chromadb` | 1.5.9 |
| Embeddings | `sentence-transformers` `all-MiniLM-L6-v2` | 5.6.1 |
| Reranker | `cross-encoder/ms-marco-MiniLM-L-6-v2` | |
| Lexical retrieval | `rank-bm25` | 0.2.2 |
| Data quality | `great-expectations` | 1.19.1 |
| Lineage | `openlineage-python` | 1.52.0 |
| Orchestration | `apache-airflow` | 2.11.2 |
| Document parsing | `pypdf`, `python-docx` | 6.14, 1.2 |

### Why `deltalake` rather than `pyspark` + `delta-spark`

The rubric permits either. `deltalake` speaks the Delta protocol directly from
Rust with no JVM, so the same code runs on a Windows host and inside WSL, the
pipeline starts in milliseconds instead of tens of seconds, and there is no
Spark session to configure. ACID commits, `MERGE`, schema enforcement and time
travel are all first-class delta-rs operations, so nothing the rubric asks for
is given up.

---

## Quick start

Three commands to install everything, then one to run the whole pipeline:

```bash
bash scripts/setup_toolchain.sh      # uv, a JDK and Kafka, all under $HOME
bash scripts/setup_python_envs.sh    # the two virtual environments
bash scripts/kafka_start.sh          # broker + topics
./scripts/suka pipeline              # ingest -> lakehouse -> RAG, every gate on the way
```

Then ask it something:

```bash
./scripts/suka ask "What is the minimum attendance requirement?"
```

```
Q: What is the minimum attendance requirement?

4.1 A student whose attendance in a course falls below 75% without an accepted
excuse is barred from sitting the final examination of that course. [1]

Sources:
  [1] CCS-REG-002 v1.4 | Attendance and Absence Policy |
      Attendance and Absence Policy > Article 4: Denial of Entry to the Final Examination
```

The first run downloads about 180 MB of models; later runs use the cache. The
sections below cover the same ground in detail.

---

## Prerequisites

- **Linux, macOS, or Windows with WSL2.** Apache Airflow does not run natively
  on Windows, and the Kafka broker wants a POSIX environment. On Windows,
  everything below is run inside WSL.
- **Python 3.11 or newer** (3.12 recommended).
- **About 4 GB of disk** and an internet connection for the first run, which
  downloads a JDK, Kafka, and roughly 180 MB of models.
- **No Docker and no root access are required.** The whole toolchain installs
  under `$HOME`.

---

## Setup

```bash
git clone <your-fork-url> suka
cd suka
```

**1. Install the toolchain** (uv, a Temurin JDK, Apache Kafka, all under `$HOME`):

```bash
bash scripts/setup_toolchain.sh
```

**2. Create the two Python environments:**

```bash
bash scripts/setup_python_envs.sh
```

This makes `~/.venvs/suka` (pipeline) and `~/.venvs/suka-airflow` (orchestration).
They are separate because Airflow's constraint set cannot be co-resolved with
the ML stack. See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md#why-two-virtual-environments).

**3. Start the Kafka broker and create the topics:**

```bash
bash scripts/kafka_start.sh
```

**4. Configure (optional):**

```bash
cp .env.example .env
```

Everything has a working default; `.env` is only needed to change the broker
address, move the data root, or switch answer generation to a hosted LLM.

---

## Running it

### Option A: the whole pipeline through Airflow (what the rubric grades)

```bash
bash scripts/airflow_init.sh
bash scripts/airflow_start.sh
```

Open <http://localhost:8080> (username `suka`, password `suka`), unpause
`suka_document_pipeline`, and trigger it.

To run the DAG start to finish without the scheduler:

```bash
source scripts/env.sh
"$SUKA_VENV_AIRFLOW/bin/airflow" dags test suka_document_pipeline 2026-08-05
```

### Option B: stage by stage from the CLI

`scripts/suka` sources the environment and runs the right interpreter, so there
is nothing to activate:

```bash
./scripts/suka build-corpus     # render the Markdown corpus into PDF / DOCX / MD
./scripts/suka produce          # publish 34 messages (22 valid + 12 deliberately broken)
./scripts/suka consume          # validate; 22 -> Bronze, 12 -> DLQ + quarantine
./scripts/suka gate bronze      # Great Expectations gate
./scripts/suka silver           # clean, deduplicate, MERGE on doc_id
./scripts/suka gate silver      # asserts one row per doc_id: proves the MERGE upserted
./scripts/suka chunk            # section-aware chunking
./scripts/suka gate chunks
./scripts/suka gold             # rebuild the four aggregate tables
./scripts/suka gate gold
./scripts/suka index            # embed into ChromaDB + build the BM25 index
./scripts/suka evaluate         # score the gold-standard question set
./scripts/suka lineage-report   # summarise the emitted OpenLineage events
```

Or all of it in one go:

```bash
./scripts/suka pipeline
```

**From Windows PowerShell**, `suka.ps1` forwards the same commands into WSL:

```powershell
.\suka.ps1 pipeline
```

### Ask it something

```bash
./scripts/suka ask "What is the minimum attendance requirement?"
./scripts/suka ask "How many credit hours is SWE 321?" --explain
```

`--explain` prints the retrieval trace: which chunks each leg found, their RRF
scores, and what the cross-encoder promoted or dropped.

```
  CHUNK                  VIA          DENSE    BM25       RRF   RERANK
  LIB-REG-001#0003       dense+bm25       3       3   0.03175     5.41
  STU-FAQ-001#0007       dense+bm25       9       1   0.03089     4.99
  ...
  promoted by reranker: LIB-REG-001#0004
  dropped by reranker:  LIB-REG-001#0005
```

---

## Expected output

A successful run produces:

| Stage | Expected |
|---|---|
| `build-corpus` | 22 documents rendered: 10 PDF, 8 DOCX, 4 Markdown |
| `produce` | 34 messages: 22 valid, 11 contract violations, 1 malformed JSON |
| `consume` | 22 accepted into Bronze, 12 quarantined, ~35% rejection rate, all 10 corruption types caught |
| `gate bronze` | PASS, 12/12 expectations |
| `silver` | 22 documents, one row per `doc_id` |
| `gate silver` | PASS, 13/13 expectations |
| `chunk` | ~248 chunks, mean ~11 per document |
| `gold` | 9 departments, 9 document types, 14 KPIs, 1 ingestion batch |
| `index` | 248 vectors of dimension 384, plus a 248-document BM25 index |
| `evaluate` | **100% answer accuracy, 100% citation rate, 100% expected-document recall** over 12 questions |

Check the state of everything at any time:

```bash
suka status                  # row counts and Delta versions for every table
suka history silver          # the Delta transaction log
```

### Proving the MERGE

Ingesting the update batch (three revised documents and two the pipeline has
never seen) drives both branches of the upsert at once:

```bash
suka produce --batch update --no-invalid && suka consume && suka silver
```

```
Consumed 5 messages: 5 accepted into Bronze (v1), 0 quarantined.
Silver: 27 Bronze rows deduplicated to 24, table now holds 24 documents (Delta version 1).
  MERGE inserted 2 and updated 3 rows (24 source rows evaluated).
```

Bronze grew because it is append-only; Silver did not, because the merge
updated in place. The three revised documents now have `revision_count = 2`
while keeping their original `first_seen_at`.

Re-running over an **unchanged** corpus reports `MERGE inserted 0 and updated 0
rows` and creates no new Delta version at all, because the merge is guarded by
a content hash.

---

## Evidence from a real run

The rubric asks for the output of a real run, not just code that would work.
Everything in [`evidence/`](evidence/) was produced by
`bash scripts/capture_evidence.sh`, which wipes the Kafka log directories and
the lakehouse first so the numbers are reproducible.

| Artefact | What it shows |
|---|---|
| [`notebooks/01_pipeline_walkthrough.ipynb`](notebooks/01_pipeline_walkthrough.ipynb) | Executed notebook with all outputs captured, walking through every deliverable |
| [`evidence/silver_documents.md`](evidence/silver_documents.md) | One row per document, and the `revision_count` / `first_seen_at` columns the MERGE maintains |
| [`evidence/gold_tables.md`](evidence/gold_tables.md) | The Gold aggregates, each at a coarser grain than Silver |
| [`evidence/quarantine.md`](evidence/quarantine.md) | Every rejected record and the exact contract clause it broke |
| [`evidence/delta_history.md`](evidence/delta_history.md) | The Delta transaction log, including MERGE insert/update counts |
| [`evidence/lineage_report.txt`](evidence/lineage_report.txt) | Every OpenLineage stage run with its terminal state and assertion counts |
| [`evidence/rag_evaluation.json`](evidence/rag_evaluation.json) | Per-question retrieval and grounding results |
| [`evidence/failure_path_demos.json`](evidence/failure_path_demos.json) | Proof that each safeguard actually fires |
| [`evidence/logs/`](evidence/logs/) | Raw stdout, including the full Airflow DAG run |

Headline numbers from that run:

- **34 messages** produced, **22 accepted** into Bronze, **12 quarantined** —
  all ten injected contract violations plus the malformed-JSON payload caught,
  each with its own recorded reason
- **MERGE inserted 2 and updated 3** rows on the update batch; a re-run over an
  unchanged corpus inserted 0 and updated 0 and created no new Delta version
- **100%** answer accuracy, citation rate and expected-document recall across
  12 gold-standard questions
- **All 14 Airflow tasks** SUCCESS
- **52 OpenLineage events** over 26 stage runs: 24 COMPLETE, 2 FAIL (the two
  deliberate failure demonstrations)
- **69 tests** passing

---

## Repository layout

```
.
├── corpus/
│   ├── CANONICAL_FACTS.md      ground truth the corpus is checked against
│   ├── source/                 22 authored documents (front matter + Markdown)
│   └── update/                 revised + new documents, for the MERGE demo
├── dags/
│   └── suka_pipeline_dag.py    the Airflow DAG
├── docs/
│   ├── ARCHITECTURE.md         design decisions and data flow
│   ├── RUBRIC_MAPPING.md       rubric requirement -> evidence
│   └── RUNBOOK.md              operating the pipeline, troubleshooting
├── evidence/                   captured output from real runs
├── notebooks/                  executed notebooks with output
├── scripts/                    toolchain, Kafka and Airflow lifecycle
├── src/suka/
│   ├── config.py               all settings, environment-driven
│   ├── contracts.py            the Pydantic data contract
│   ├── corpus.py               Markdown -> PDF / DOCX renderer
│   ├── lineage.py              OpenLineage emitter
│   ├── demos.py                executable failure-path proofs
│   ├── ingestion/              document loading, Kafka produce/consume
│   ├── lakehouse/              Delta schemas, Bronze, Silver, Gold
│   ├── quality/                Great Expectations suites and gates
│   └── rag/                    chunking, embeddings, hybrid search, answers
└── tests/
```

---

## Configuration

All settings are environment variables with working defaults; see
[`.env.example`](.env.example) for the full list.

| Variable | Default | Purpose |
|---|---|---|
| `SUKA_KAFKA_BOOTSTRAP_SERVERS` | `localhost:9092` | Broker address |
| `SUKA_DATA_ROOT` | `<repo>/data` | Where the lakehouse, vectors and lineage live |
| `SUKA_EMBEDDING_MODEL` | `all-MiniLM-L6-v2` | Bi-encoder |
| `SUKA_RERANKER_MODEL` | `ms-marco-MiniLM-L-6-v2` | Cross-encoder |
| `SUKA_CHUNK_SIZE` / `SUKA_CHUNK_OVERLAP` | `900` / `150` | Chunking |
| `SUKA_RETRIEVAL_TOP_K` / `SUKA_RERANK_TOP_N` | `50` / `5` | Retrieve wide, rerank to a few |
| `SUKA_RRF_K` | `60` | Reciprocal Rank Fusion constant |
| `SUKA_ANSWER_PROVIDER` | `extractive` | `extractive` runs offline; `anthropic` uses Claude |
| `SUKA_LINEAGE_TRANSPORT` | `file` | `file` writes JSONL; `http` posts to Marquez |

---

## A note on the corpus

The 22 documents describe **Najd University, which does not exist**. They were
written from scratch for this project so the repository can be published
without redistributing any real institution's copyrighted policies.

The corpus is deliberately *internally consistent*:
[`corpus/CANONICAL_FACTS.md`](corpus/CANONICAL_FACTS.md) is the single source of
truth every document is written against. Without it there would be nothing to
evaluate retrieval against, because no answer could be called correct.

---

## Training program attribution

This project was completed under **Modern Data Engineering for AI Systems**, a
five-day capstone delivered by **SDAIA Academy** via Learning Space, trained by
**Mohammed Albeladi**.

SDAIA Academy on GitHub: **<https://github.com/SDAIAAcademy>**

The five course days map onto the pipeline directly: Day 1 (lakehouse
foundations) is the Delta layer, Day 2 (real-time pipelines) is the Kafka
ingestion boundary, Day 3 (vector databases and advanced RAG) is the retrieval
stack, Day 4 (data quality, governance and lineage) is the gates and
OpenLineage, and Day 5 (architecture integration) is the Airflow DAG that ties
them together.

---

## License

MIT. See [LICENSE](LICENSE).
