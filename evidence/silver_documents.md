# Silver layer

Exactly one row per document, maintained by a Delta MERGE keyed on `doc_id`.
`revision_count` is incremented by the merge and `first_seen_at` is carried
forward from the target, which is why a revised document keeps its history
instead of looking brand new.


**24 documents, 24 distinct `doc_id` values** (these must be equal, and the Silver quality gate asserts it).


## Documents

| doc_id | version | doc_type | department | source_format | page_count | word_count | section_count | revision_count |
|---|---|---|---|---|---|---|---|---|
| ADM-ADM-001 | v2.2 | admission_policy | Deanship of Admissions and Registration | pdf | 4 | 866 | 11 | 1 |
| ADM-ADM-002 | v1.5 | admission_policy | Deanship of Admissions and Registration | docx | 2 | 908 | 9 | 1 |
| CCS-EXM-001 | v2.1 | exam_regulation | College of Computing and Information Sciences | pdf | 4 | 1175 | 11 | 2 |
| CCS-GRD-001 | v1.3 | graduation_requirement | College of Computing and Information Sciences | pdf | 4 | 849 | 9 | 1 |
| CCS-REG-001 | v3.0 | academic_regulation | College of Computing and Information Sciences | pdf | 4 | 947 | 13 | 2 |
| CCS-REG-002 | v1.4 | academic_regulation | College of Computing and Information Sciences | docx | 2 | 895 | 9 | 1 |
| CCS-REG-003 | v1.2 | academic_regulation | College of Computing and Information Sciences | docx | 2 | 903 | 10 | 1 |
| CSC-PLN-001 | v2.0 | study_plan | Department of Computer Science | pdf | 5 | 822 | 13 | 1 |
| CYS-CRS-001 | v1.2 | course_description | Department of Cybersecurity | md | 2 | 875 | 9 | 1 |
| CYS-PLN-001 | v1.0 | study_plan | Department of Cybersecurity | pdf | 5 | 981 | 13 | 1 |
| DSA-CRS-001 | v1.4 | course_description | Department of Data Science and Artificial I... | docx | 2 | 841 | 9 | 1 |
| DSA-PLN-001 | v1.4 | study_plan | Department of Data Science and Artificial I... | pdf | 5 | 833 | 13 | 1 |
| GRS-PLN-001 | v1.1 | study_plan | Deanship of Graduate Studies | docx | 2 | 851 | 10 | 1 |
| GRS-REG-001 | v1.8 | academic_regulation | Deanship of Graduate Studies | pdf | 4 | 876 | 10 | 1 |
| LIB-REG-001 | v1.1 | academic_regulation | Deanship of Library Affairs | md | 2 | 919 | 9 | 1 |
| REG-FAQ-001 | v1.6 | faq | Deanship of Admissions and Registration | md | 2 | 916 | 23 | 1 |
| SCH-SCH-001 | v2.0 | scholarship_policy | Deanship of Student Affairs | pdf | 4 | 866 | 9 | 1 |
| SCH-SCH-002 | v1.0 | scholarship_policy | Deanship of Student Affairs | docx | 2 | 895 | 9 | 1 |
| STU-CND-001 | v3.0 | academic_regulation | Deanship of Student Affairs | pdf | 4 | 889 | 9 | 1 |
| STU-FAQ-001 | v2.3 | faq | Deanship of Student Affairs | md | 2 | 979 | 26 | 1 |
| STU-HBK-001 | v4.2 | student_handbook | Deanship of Student Affairs | pdf | 4 | 834 | 9 | 1 |
| STU-HSG-001 | v1.0 | academic_regulation | Deanship of Student Affairs | docx | 3 | 1141 | 11 | 1 |
| SWE-CRS-001 | v2.1 | course_description | Department of Software Engineering | docx | 3 | 1021 | 12 | 1 |
| SWE-PLN-001 | v2.2 | study_plan | Department of Software Engineering | pdf | 5 | 988 | 14 | 2 |



## Documents revised by a MERGE update

| doc_id | version | revision_count | first_seen_at | last_updated_at |
|---|---|---|---|---|
| CCS-EXM-001 | v2.1 | 2 | 2026-08-05 20:35:24.130762+00:00 | 2026-08-05 20:37:19.780882+00:00 |
| CCS-REG-001 | v3.0 | 2 | 2026-08-05 20:35:24.130762+00:00 | 2026-08-05 20:37:19.780882+00:00 |
| SWE-PLN-001 | v2.2 | 2 | 2026-08-05 20:35:24.130762+00:00 | 2026-08-05 20:37:19.780882+00:00 |


