# Evidence

Captured from a real pipeline run at 2026-08-05T23:42:01+00:00.

| File | What it shows |
|---|---|
| [silver_documents.md](silver_documents.md) | One row per document, and the merge-maintained history columns |
| [gold_tables.md](gold_tables.md) | The Gold aggregates, at a coarser grain than Silver |
| [quarantine.md](quarantine.md) | Every rejected record and the contract clause it broke |
| [delta_history.md](delta_history.md) | The ACID transaction log, including MERGE row counts |
| [lineage_report.txt](lineage_report.txt) | Every OpenLineage stage run with its terminal state |
| [lineage_graph.mmd](lineage_graph.mmd) | Dataset-level lineage graph (Mermaid) |
| [rag_evaluation.json](rag_evaluation.json) | Gold-standard question set results |
| [failure_path_demos.json](failure_path_demos.json) | Proof that the safeguards actually fire |
| [logs/02_airflow_dag_run.log](logs/02_airflow_dag_run.log) | A full Airflow DAG run, all 14 tasks SUCCESS |
| [logs/08_airflow_gate_failure.log](logs/08_airflow_gate_failure.log) | A DAG run against corrupted Silver: the gate fails and every downstream task stays unrun |
| [logs/](logs/) | Raw stdout from every stage of the real runs |

