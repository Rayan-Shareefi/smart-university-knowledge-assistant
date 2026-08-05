# Runbook

Operating the pipeline day to day, and what to do when something breaks.

---

## Starting from nothing

One command does everything below:

```
RUN.cmd            # Windows - use the .cmd, not the .ps1
```

```bash
./RUN.sh           # Linux / macOS
```

The individual steps, if you want them separately:

```bash
bash scripts/setup_toolchain.sh      # uv, Temurin JDK, Apache Kafka - all under $HOME
bash scripts/setup_python_envs.sh    # ~/.venvs/suka and ~/.venvs/suka-airflow
bash scripts/kafka_start.sh          # broker + topics
```

Then either run the DAG:

```bash
bash scripts/airflow_init.sh
bash scripts/airflow_start.sh        # UI at http://localhost:8080, suka / suka
```

or drive the stages by hand:

```bash
source scripts/env.sh
alias suka="$SUKA_PY -m suka.cli"
suka pipeline
```

To reproduce everything from a clean slate and capture the output:

```bash
bash scripts/capture_evidence.sh
```

---

## Everyday commands

| Command | What it does |
|---|---|
| `suka status` | Row counts and Delta versions for every table, plus vector-store and index state |
| `suka history silver` | The Delta transaction log, with MERGE row counts |
| `suka ask "..." --explain` | Answer a question and print the full retrieval trace |
| `suka lineage-report` | Replay the OpenLineage events into a run table and a Mermaid graph |
| `suka demo` | Prove the failure paths still behave correctly |
| `suka evidence` | Write Markdown snapshots of the lakehouse |
| `suka inject-fault duplicate-doc-id` | Deliberately corrupt Silver, so the next gate run fails. Used to evidence that a failed gate halts the DAG. Repair with `suka reset` and a fresh pipeline run. |
| `suka reset` | Delete the lakehouse, vector store and GE state (keeps lineage) |
| `suka reset --all` | The above, and the lineage events file |

---

## Lifecycle

### Kafka

```bash
bash scripts/kafka_start.sh          # idempotent; formats storage on first run
bash scripts/kafka_stop.sh           # graceful shutdown, keeps the data
bash scripts/kafka_stop.sh --purge   # also wipes the log dirs, forcing a fresh format
```

Broker log: `~/.suka/kafka.out`. Data: `~/.suka/kafka-logs`.

### Airflow

```bash
bash scripts/airflow_start.sh
bash scripts/airflow_stop.sh
```

Logs: `~/.suka/airflow-scheduler.out`, `~/.suka/airflow-webserver.out`.
`AIRFLOW_HOME` defaults to `~/airflow-suka`.

Run the DAG without the scheduler, which is the fastest way to check a change:

```bash
source scripts/env.sh
export AIRFLOW_HOME SUKA_REPO_ROOT SUKA_PYTHON="$SUKA_PY"
"$SUKA_VENV_AIRFLOW/bin/airflow" dags test suka_document_pipeline 2026-08-05
```

---

## Troubleshooting

### `RUN.ps1 cannot be loaded because running scripts is disabled on this system`

Windows ships with PowerShell's execution policy set to Restricted, which
blocks every `.ps1` file on a machine that has never been configured for
PowerShell scripting. It is the default, not something anyone changed.

Use the batch wrapper, which the policy does not apply to:

```
RUN.cmd
```

`RUN.cmd` launches the same script with a bypass scoped to that one
invocation, so nothing about the machine's configuration changes. The same
applies to `suka.cmd` in place of `suka.ps1`.

A one-off from an already-open PowerShell window also works:

```
powershell -ExecutionPolicy Bypass -File .\RUN.ps1
```

but note that the bypass covers only that single command, so the next
`.\RUN.ps1 ...` will be blocked again. `RUN.cmd` is the durable answer.

### `NoBrokersAvailable`, or `produce` hangs

The broker is not up.

```bash
bash scripts/kafka_start.sh
tail -40 ~/.suka/kafka.out
```

If the broker refuses to start after a hard kill, the KRaft metadata log may be
inconsistent. Purge and reformat:

```bash
bash scripts/kafka_stop.sh --purge && bash scripts/kafka_start.sh
```

### `consume` reports 0 messages

The consumer group has already read to the end of the topic. Offsets are per
group, so either produce a new batch, or re-read from the beginning with a
fresh group:

```bash
SUKA_KAFKA_CONSUMER_GROUP=suka-ingestion-$(date +%s) suka consume
```

### A quality gate fails

That is the gate working. Read what it says:

```bash
suka gate silver          # prints every expectation with pass/fail
```

The failure names the expectation, the column, and the observed value. Common
causes:

| Failure | Likely cause |
|---|---|
| `expect_column_values_to_be_unique(doc_id)` on Silver | The MERGE appended instead of upserting. Check the merge predicate in `lakehouse/silver.py`. |
| `expect_column_values_to_be_between(chunk_chars)` | The chunker produced an oversized chunk. Check `SUKA_CHUNK_SIZE` against the gate ceiling in `quality/gate.py`. |
| `expect_column_values_to_be_between(accepted_records, min=1)` on Gold | A whole batch was rejected. Look at `evidence/quarantine.md` — the producer and the contract have diverged. |
| `expect_table_row_count_to_be_between` | An upstream stage produced nothing. Work backwards with `suka status`. |

### `DataContextRequiredError` from Great Expectations

A suite was built before a context existed. Suites must be passed to
`run_gate` as **factories**, not instances — from GE 1.x,
`suite.add_expectation()` reaches for the active project's expectations store.

### The RAG evaluation fails

```bash
suka evaluate --no-fail    # report without failing, to see which questions missed
suka ask "<the missed question>" --explain
```

The trace shows whether the problem is retrieval (the right chunk never came
back) or selection (it came back but a worse statement was quoted). If
`expected_doc_recall` is high but accuracy is low, it is selection.

### Schema mismatch on a Delta write

```
SchemaMismatchError: Cannot cast schema, number of fields does not match: 22 vs 21
```

This is schema enforcement doing its job. Either the producer is sending a
field the table does not declare, or a transform gained or lost a column.
Compare against `lakehouse/schemas.py`. Do **not** reach for
`schema_mode="merge"` to make it go away; that is precisely the silent drift
the declared schema exists to prevent.

### Models re-download on every run

`HF_HOME` is not set. `scripts/env.sh` sets it to `~/.cache/huggingface`;
source it, or export it yourself.

### Airflow will not start on Windows

It cannot. Airflow requires a POSIX environment. Run everything inside WSL; the
repository can stay on the Windows drive and is reached at
`/mnt/<drive>/...`.

---

## Re-running safely

Every stage is re-runnable:

| Stage | Behaviour on re-run |
|---|---|
| `produce` | Publishes a fresh batch with a new `batch_id` |
| `consume` | Reads only what the consumer group has not yet seen |
| `silver` | MERGE is guarded by a content hash, so unchanged documents produce **no** update and **no** new Delta version |
| `chunk`, `gold` | Fully recomputed and overwritten from Silver |
| `index` | Collection is dropped and rebuilt, so vectors for deleted chunks cannot linger |

Re-running the whole pipeline over an unchanged corpus is therefore a no-op at
the Silver layer and idempotent everywhere else. Bronze does grow, by design:
it is the append-only audit record of what arrived.

---

## Where things live

| What | Path |
|---|---|
| Delta tables | `data/lakehouse/{bronze,silver,gold,quarantine}/` |
| Vector store | `data/vectorstore/` |
| BM25 index | `data/vectorstore/bm25_index.pkl` |
| Lineage events | `data/lineage/events.jsonl` |
| Great Expectations project | `data/gx/` |
| Rendered corpus | `data/raw_documents/`, `data/raw_documents_update/` |
| Evidence | `evidence/` |
| Kafka data and logs | `~/.suka/` |
| Airflow home | `~/airflow-suka/` |
| Virtual environments | `~/.venvs/suka`, `~/.venvs/suka-airflow` |

Everything under `data/` is generated and git-ignored; `corpus/` is the
version-controlled source of truth.

---

## Pointing the pipeline elsewhere

Nothing needs a code change:

```bash
export SUKA_KAFKA_BOOTSTRAP_SERVERS=broker.internal:9092
export SUKA_DATA_ROOT=/mnt/lake/suka
export SUKA_EMBEDDING_MODEL=intfloat/multilingual-e5-base   # e.g. for Arabic
export SUKA_LINEAGE_TRANSPORT=http
export OPENLINEAGE_URL=http://marquez:5000
export SUKA_ANSWER_PROVIDER=anthropic
export ANTHROPIC_API_KEY=...
```
