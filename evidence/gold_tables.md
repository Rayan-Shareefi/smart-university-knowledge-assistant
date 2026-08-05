# Gold layer

Every table changes the grain. None is one row per document, so none is a
copy of Silver with extra columns.

_Silver holds **24** documents; the tables below are all coarser._


## `gold.department_summary` - one row per department (9 rows)

| department | document_count | distinct_doc_types | total_pages | total_words | avg_words_per_document | avg_pages_per_document | total_chunks | earliest_effective_date | latest_effective_date | documents_revised |
|---|---|---|---|---|---|---|---|---|---|---|
| Deanship of Student Affairs | 6 | 4 | 18 | 5399 | 899.8 | 3.0 | 67 | 2023-09-01 | 2025-09-01 | 0 |
| College of Computing and Information Sciences | 5 | 3 | 16 | 4493 | 898.6 | 3.2 | 56 | 2024-09-01 | 2025-09-01 | 2 |
| Deanship of Admissions and Registration | 3 | 2 | 8 | 2690 | 896.7 | 2.67 | 40 | 2024-08-01 | 2025-01-15 | 0 |
| Deanship of Graduate Studies | 2 | 2 | 6 | 1727 | 863.5 | 3.0 | 21 | 2024-09-01 | 2024-09-01 | 0 |
| Department of Cybersecurity | 2 | 2 | 7 | 1784 | 892.0 | 3.5 | 23 | 2024-09-01 | 2025-09-01 | 0 |
| Department of Software Engineering | 2 | 2 | 8 | 1923 | 961.5 | 4.0 | 26 | 2024-09-01 | 2025-09-01 | 1 |
| Department of Data Science and Artificial Intelligence | 2 | 2 | 7 | 1676 | 838.0 | 3.5 | 23 | 2024-09-01 | 2024-09-01 | 0 |
| Deanship of Library Affairs | 1 | 1 | 2 | 919 | 919.0 | 2.0 | 9 | 2024-02-01 | 2024-02-01 | 0 |
| Department of Computer Science | 1 | 1 | 5 | 826 | 826.0 | 5.0 | 15 | 2024-09-01 | 2024-09-01 | 0 |



## `gold.doc_type_summary` - one row per document type (9 rows)

| doc_type | document_count | distinct_departments | total_pages | avg_words_per_document | avg_chunks_per_document | share_of_corpus_pct |
|---|---|---|---|---|---|---|
| academic_regulation | 7 | 4 | 20 | 905.6 | 10.86 | 25.97 |
| study_plan | 5 | 5 | 22 | 864.6 | 14.0 | 28.57 |
| course_description | 3 | 3 | 7 | 912.3 | 9.0 | 9.09 |
| faq | 2 | 2 | 4 | 947.5 | 19.0 | 5.19 |
| admission_policy | 2 | 1 | 6 | 887.0 | 10.5 | 7.79 |
| scholarship_policy | 2 | 1 | 6 | 880.5 | 9.0 | 7.79 |
| exam_regulation | 1 | 1 | 4 | 925.0 | 11.0 | 5.19 |
| graduation_requirement | 1 | 1 | 4 | 849.0 | 10.0 | 5.19 |
| student_handbook | 1 | 1 | 4 | 834.0 | 9.0 | 5.19 |



## `gold.corpus_kpis` - one row per corpus-wide metric (14 rows)

| metric | value | unit |
|---|---|---|
| total_documents | 24.0 | documents |
| total_departments | 9.0 | departments |
| total_doc_types | 9.0 | types |
| total_pages | 77.0 | pages |
| total_words | 21437.0 | words |
| total_chunks | 280.0 | chunks |
| avg_words_per_document | 893.2 | words |
| avg_pages_per_document | 3.21 | pages |
| avg_chunks_per_document | 11.67 | chunks |
| avg_chunk_chars | 515.1 | characters |
| total_reading_minutes | 97.4 | minutes |
| documents_revised | 3.0 | documents |
| quarantined_records | 12.0 | records |
| corpus_rejection_rate_pct | 33.33 | percent |



## `gold.ingestion_quality` - one row per ingestion batch, joining Bronze acceptances to quarantine rejections (2 rows)

| batch_id | accepted_records | rejected_records | total_records | rejection_rate_pct | distinct_rejection_reasons | top_rejection_field |
|---|---|---|---|---|---|---|
| batch-20260805T204556Z-1936ad | 22 | 12 | 34 | 35.29 | 9 | <root> |
| batch-20260805T204744Z-750e4b | 5 | 0 | 5 | 0.0 | 0 | none |


