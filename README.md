# Smart University Knowledge Assistant (SUKA)

An end-to-end modern data-engineering pipeline that turns a pile of university
documents into a question-answering assistant whose answers are **grounded in,
and cite, the source regulations**.

> Capstone project for **Modern Data Engineering for AI Systems**
> SDAIA Academy, delivered via Learning Space | 5-day capstone | Trainer: Mohammed Albeladi
> Reference: [github.com/SDAIAAcademy](https://github.com/SDAIAAcademy)

## Run it

Open a terminal in this folder and type one command.

**Windows:**

```
RUN.cmd
```

**Linux or macOS:**

```bash
./RUN.sh
```

That installs every prerequisite into your home folder, starts the Kafka
broker, runs the whole pipeline and answers a question to prove it worked. No
Docker, no administrator rights, nothing installed system-wide, no manual
configuration. Run it again any time; each step skips what is already there.

Then ask it anything:

```
RUN.cmd --ask "How many credit hours is SWE 321?"
```

Details, and why Windows needs WSL, are in [Running it](#running-it--start-here).

Prefer not to run anything? Everything a real run produced is already committed:
[`notebooks/01_pipeline_walkthrough.ipynb`](notebooks/01_pipeline_walkthrough.ipynb)
is an executed notebook with all output captured, and [`evidence/`](evidence/)
holds the logs, the lakehouse snapshots and the Airflow runs.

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
        PDF["PDF<br/>11 documents"]
        DOCX["DOCX<br/>7 documents"]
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
| 4 | **Orchestration** (15) | [`dags/suka_pipeline_dag.py`](dags/suka_pipeline_dag.py) | An `apache-airflow` 2.11 DAG wiring all 15 tasks, from rendering the corpus through to the lineage report. Gates are their own tasks that exit non-zero, so Airflow's default `all_success` trigger rule means nothing downstream is ever scheduled, and the run is recorded **failed**. |
| 5 | **Quality + Lineage** (15) | [`src/suka/quality/`](src/suka/quality/), [`src/suka/lineage.py`](src/suka/lineage.py) | `great-expectations` 1.19 suites that **raise** and halt the pipeline, plus `openlineage-python` START / COMPLETE / FAIL events per stage carrying schema and `dataQualityAssertions` facets. |

**Proving the failure paths** (rubric: *"prove the failure paths, not just the
happy path"*) is a first-class command:

```
suka.cmd demo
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

## Running it — start here

**On Windows**, from a terminal in this folder:

```
RUN.cmd
```

**On Linux or macOS**:

```bash
./RUN.sh
```

There are three launcher files and no more: `RUN.cmd` is the Windows entry
point, `RUN.sh` is the implementation it calls inside WSL and the entry point
on Linux and macOS, and `suka.cmd` is a Windows shortcut to the `suka` command
below. `RUN.cmd` is a batch file rather than a PowerShell script because
Windows sets PowerShell's execution policy to Restricted by default, which
refuses to run `.ps1` files at all.

Double-clicking `RUN.cmd` works too: it holds the window open at the end so the
output can be read. Either way the whole run is also written to
`logs\last-run.log`.

That is the whole thing. One command installs every prerequisite into your home
folder, starts the Kafka broker, runs the complete pipeline, and then answers a
question to prove it worked. It is safe to run again: each step detects what is
already there and skips it.

Then ask it anything:

```powershell
RUN.cmd --ask "How many credit hours is SWE 321?"
```

```
Q: How many credit hours is SWE 321?

Software Engineering Core Course Descriptions > Course descriptions >
SWE 321 Software Architecture and Design [1]
Credit hours: 3 | Prerequisites: SWE 312, SWE 226 [1]

Sources:
  [1] SWE-CRS-001 v2.1 | Software Engineering Core Course Descriptions
```

To see the Airflow DAG, which is the orchestration deliverable, add `--airflow`
and open <http://localhost:8080> (username `suka`, password `suka`):

```
RUN.cmd --airflow
```

### What it needs, and what it does not

| | |
|---|---|
| **Needs** | Windows with WSL, or any Linux/macOS machine. About 4 GB of disk. Internet for the first run. |
| **Does not need** | Docker. Administrator or `sudo` rights. Anything installed system-wide. Any manual configuration. |

Everything is installed under your home directory and can be removed by
deleting three folders (`~/.venvs`, `~/opt`, `~/.suka`).

### Why this needs WSL on Windows

Not a preference, a hard requirement of the stack the capstone specifies:

- **Apache Airflow does not run on Windows.** It imports POSIX-only modules
  (`pwd`, `fcntl`). The Airflow project does not support Windows, and
  deliverable 4 requires a real Airflow DAG.
- **The Apache Kafka broker is not supported on Windows** either. Deliverable 1
  requires a real broker, not a queue standing in for one.

Docker would not avoid this: on Windows, Docker Desktop itself runs on WSL2, so
it would mean the same dependency plus a large extra install. WSL is a built-in
Windows feature, and `RUN.cmd` tells you the exact command if it is missing.

Only the broker and Airflow need it. The rest of the pipeline is ordinary
Python.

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

## Manual setup — what `RUN` does for you

`RUN.cmd` / `RUN.sh` performs every step below automatically. They are written
out here so the pipeline is not a black box, and so individual steps can be
re-run on their own.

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

## Running individual stages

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
# The DAG reads SUKA_PYTHON to locate the pipeline environment. env.sh exports
# that path as SUKA_PY, so it has to be handed across under the name the DAG
# looks for; without it the DAG falls back to a default that is only correct
# by coincidence.
export AIRFLOW_HOME SUKA_REPO_ROOT
export SUKA_PYTHON="$SUKA_PY"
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

**From Windows**, `suka.cmd` forwards the same commands into WSL:

```
suka.cmd pipeline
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

A successful run produces the following. These are the numbers for a **fresh
run over the initial 22-document batch**. The snapshots under `evidence/` were
captured *after* the update batch was also ingested, so they legitimately show
larger figures — 24 documents, 280 chunks and 2 ingestion batches. Both are
correct; they describe different points in the same run.

| Stage | Expected |
|---|---|
| `build-corpus` | 22 documents rendered: 11 PDF, 7 DOCX, 4 Markdown |
| `produce` | 34 messages: 22 valid, 11 contract violations, 1 malformed JSON |
| `consume` | 22 accepted into Bronze, 12 quarantined, ~35% rejection rate, all 10 corruption types caught |
| `gate bronze` | PASS, 12/12 expectations |
| `silver` | 22 documents, one row per `doc_id` |
| `gate silver` | PASS, 13/13 expectations |
| `chunk` | 249 chunks, mean 11.3 per document |
| `gold` | 9 departments, 9 document types, 14 KPIs, 1 ingestion batch |
| `index` | 249 vectors of dimension 384, plus a 249-document BM25 index |
| `evaluate` | **100% answer accuracy, 100% citation rate, 100% expected-document recall** over 12 questions |

Check the state of everything at any time:

```
suka.cmd status                  # row counts and Delta versions for every table
suka.cmd history silver          # the Delta transaction log
```

On Linux or macOS use `./scripts/suka` in place of `suka.cmd`.

### Proving the MERGE

Ingesting the update batch (three revised documents and two the pipeline has
never seen) drives both branches of the upsert at once:

```
suka.cmd produce --batch update --no-invalid
suka.cmd consume
suka.cmd silver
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
a content hash. [`evidence/logs/02b_idempotent_rerun.log`](evidence/logs/02b_idempotent_rerun.log)
captures exactly that: Bronze grows from 22 rows to 44 because it is
append-only, while Silver stays at 22 rows and Delta version 0.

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
| [`evidence/logs/02_airflow_dag_run.log`](evidence/logs/02_airflow_dag_run.log) | A full Airflow DAG run, every task SUCCESS |
| [`evidence/logs/08_airflow_gate_failure.log`](evidence/logs/08_airflow_gate_failure.log) | A DAG run against deliberately corrupted Silver: `gate_silver` FAILED, the six downstream stages were never scheduled (the log lists them as `unrunnable tasks`), and the run ended `state=failed` |
| [`evidence/logs/02b_idempotent_rerun.log`](evidence/logs/02b_idempotent_rerun.log) | The same batch ingested twice: Bronze 22 → 44 rows, Silver unchanged at 22 rows and version 0 |
| [`evidence/logs/`](evidence/logs/) | Raw stdout from every stage |

Headline numbers from that run:

- **34 messages** produced, **22 accepted** into Bronze, **12 quarantined** —
  all ten distinct violation types plus the malformed-JSON payload caught (12
rejections in total, because the `doc_id` pattern is broken by two documents),
  each with its own recorded reason
- **MERGE inserted 2 and updated 3** rows on the update batch; a re-run over an
  unchanged corpus inserted 0 and updated 0 and created no new Delta version
- **100%** answer accuracy, citation rate and expected-document recall across
  12 gold-standard questions
- **All 15 Airflow tasks** SUCCESS on a healthy run (`state=success`)
- **A second DAG run against deliberately corrupted Silver**: `gate_silver`
  FAILED, the six downstream stages **never ran at all**, and the run was
  recorded `state=failed`
- **76 tests** passing

---

## Repository layout

```
.
├── RUN.cmd                     start here on Windows
├── RUN.sh                      start here on Linux / macOS; RUN.cmd calls this
├── suka.cmd                    Windows shortcut to the suka command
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
| `SUKA_EMBEDDING_MODEL` | `sentence-transformers/all-MiniLM-L6-v2` | Bi-encoder |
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

`tests/test_corpus_consistency.py` enforces it, including the arithmetic: the
eight semester subtotals of every undergraduate study plan must sum to exactly
132, and any prose claim about a credit total must match the plan's own tables.
That check found a real error, where all three plans claimed a student "reaches
exactly 100 credit hours at the end of Semester 6" while their own subtotals
summed to 102.

Entries such as `XXX 3xx | Major Elective I` in the study plans are not
placeholders. That is the ordinary catalogue notation for "any 300-level course
from the department's approved elective list", the same way a real study plan
writes it.

---

## Training program attribution

| | |
|---|---|
| **Program** | Modern Data Engineering for AI Systems |
| **Academy** | SDAIA Academy |
| **Delivered via** | Learning Space |
| **Format** | 5-day capstone |
| **Trainer** | Mohammed Albeladi |
| **Cohort / session dates** | 2 - 6 August 2026 |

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
