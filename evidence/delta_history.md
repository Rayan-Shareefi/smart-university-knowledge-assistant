# Delta transaction log

The ACID commit history of every table. The Silver entries are where the
MERGE operations appear, with the rows each one inserted and updated.


## `bronze.documents` (current version 1, 27 rows)

| version | operation | metrics |
|---|---|---|
| 0 | WRITE | - |
| 1 | WRITE | - |



## `quarantine.documents` (current version 0, 12 rows)

| version | operation | metrics |
|---|---|---|
| 0 | WRITE | - |



## `silver.documents` (current version 1, 24 rows)

| version | operation | metrics |
|---|---|---|
| 0 | WRITE | - |
| 1 | MERGE | num_output_rows=24, num_source_rows=24, num_target_rows_copied=19, num_target_rows_dele... |



## `silver.document_chunks` (current version 1, 280 rows)

| version | operation | metrics |
|---|---|---|
| 0 | WRITE | - |
| 1 | WRITE | - |



## `gold.department_summary` (current version 1, 9 rows)

| version | operation | metrics |
|---|---|---|
| 0 | WRITE | - |
| 1 | WRITE | - |



## `gold.doc_type_summary` (current version 1, 9 rows)

| version | operation | metrics |
|---|---|---|
| 0 | WRITE | - |
| 1 | WRITE | - |



## `gold.corpus_kpis` (current version 1, 14 rows)

| version | operation | metrics |
|---|---|---|
| 0 | WRITE | - |
| 1 | WRITE | - |



## `gold.ingestion_quality` (current version 1, 2 rows)

| version | operation | metrics |
|---|---|---|
| 0 | WRITE | - |
| 1 | WRITE | - |


