# Canonical facts for the Najd University corpus

The document corpus in `corpus/source/` is **synthetic**. Najd University does
not exist; no real institution's regulations are reproduced here. The corpus is
written from scratch so the repository can be published without redistributing
anyone's copyrighted policy documents.

Because the whole point of the RAG stage is to give **verifiable, cited**
answers, the corpus has to be internally consistent: if two documents disagree
about the passing GPA, there is no ground truth to evaluate retrieval against.
This file is that ground truth. Every number below appears in at least one
source document, and no source document contradicts it.

`tests/test_corpus_consistency.py` asserts these facts still hold after any
edit to the corpus.

---

## Institution

| Item | Value |
|---|---|
| University | Najd University (fictional), Riyadh, Saudi Arabia |
| Colleges | College of Computing and Information Sciences (CCIS) |
| CCIS departments | Computer Science; Software Engineering; Data Science and Artificial Intelligence; Cybersecurity; Information Systems |
| Deanships | Admissions and Registration; Student Affairs; Graduate Studies; Library Affairs |
| Academic year | Fall and Spring (15 teaching weeks each) plus an optional 8-week Summer session |

## Grading scale (4.00)

| Grade | Percentage | Points |
|---|---|---|
| A+ | 95–100 | 4.00 |
| A | 90–94 | 3.75 |
| B+ | 85–89 | 3.50 |
| B | 80–84 | 3.00 |
| C+ | 75–79 | 2.50 |
| C | 70–74 | 2.00 |
| D+ | 65–69 | 1.50 |
| D | 60–64 | 1.00 |
| F | below 60 | 0.00 |

Non-numeric marks: `W` withdrawn, `IC` incomplete, `IP` in progress,
`DN` denied entry to the final examination.

## Undergraduate study

| Item | Value |
|---|---|
| Credit hours for a bachelor's degree | **132** |
| Breakdown | University 24, College 33, Major 60, Major electives 12, Free elective 3 |
| Minimum cumulative GPA to graduate | **2.00** |
| Minimum duration | 8 semesters |
| Maximum duration | **7 academic years (14 regular semesters)** |
| Normal semester load | 12–18 credit hours |
| Load with cumulative GPA ≥ 3.50 | up to 21 credit hours |
| Below 12 credit hours | part-time; requires College Council approval |
| Preparatory year | 1 year, 30 credit hours, not counted toward the 132 |

## Attendance and assessment

| Item | Value |
|---|---|
| Minimum attendance | **75%** of scheduled sessions |
| Below 75% without an accepted excuse | barred from the final examination, grade `DN` (counts as F) |
| Coursework weight | 30% |
| Midterm examination weight | 30% |
| Final examination weight | **40%** |
| Course withdrawal deadline | end of **week 12** (grade `W`) |
| Add/drop period | first **2 weeks** of the semester |
| Maximum attempts at one course | **3** |
| Grade used after a repeat | the **highest** grade obtained |

## Academic standing

| Item | Value |
|---|---|
| Academic warning | issued when the cumulative GPA falls below 2.00 |
| Dismissal | after **3 consecutive** academic warnings |
| Probation load cap | 12 credit hours while under warning |
| Dean's List | semester GPA ≥ 3.50 with at least 15 credit hours and no grade below C |

## Admission

| Item | Value |
|---|---|
| Secondary school average | ≥ **80%** |
| Qudurat / GAT | ≥ **75** |
| Tahsili / SAAT | ≥ **70** |
| Composite weighting | 30% secondary school + 30% Qudurat + 40% Tahsili |
| English exit requirement (preparatory year) | STEP ≥ 65, or IELTS ≥ 5.5, or TOEFL iBT ≥ 61 |
| Transfer applicant minimum GPA | **2.50** at the previous institution |
| Maximum transferred credit hours | **40** |
| Transferred course minimum grade | C (2.00) |

## Graduation project

| Item | Value |
|---|---|
| Courses | SWE 498 Graduation Project I, SWE 499 Graduation Project II |
| Credit hours | 3 + 3 = **6** |
| Prerequisite to register SWE 498 | at least 100 credit hours completed |
| Team size | 2–4 students |

## Scholarships and financial aid

| Item | Value |
|---|---|
| Merit scholarship GPA | ≥ **3.50** cumulative |
| Merit scholarship stipend | **SAR 1,000** per month |
| Merit scholarship load requirement | full-time, ≥ 12 credit hours |
| Need-based aid stipend | SAR 750 per month |
| Need-based household income ceiling | SAR 8,000 per month |
| Excellence award | top 5% of the college, one-off SAR 5,000 |
| Renewal | reviewed at the end of every semester |
| Disqualification | any disciplinary sanction, or GPA falling below the threshold for two consecutive semesters |

## Graduate study (MSc)

| Item | Value |
|---|---|
| Credit hours | **42** (30 taught + 12 thesis) |
| Minimum cumulative GPA | **3.00** |
| Maximum duration | 4 academic years |
| Admission GPA | bachelor's cumulative GPA ≥ 3.00 |
| Admission English | IELTS ≥ 6.0 or TOEFL iBT ≥ 79 |
| Thesis defence | public, examined by a 3-member committee |

## Library

| Item | Value |
|---|---|
| Loan period | 14 days |
| Simultaneous loans | 5 items |
| Renewals | 2, if no hold is placed |
| Overdue fine | SAR 2 per item per day |
| Fine ceiling | SAR 200 per item |

## Student housing

| Item | Value |
|---|---|
| Fee | SAR 3,000 per semester |
| Eligibility | students whose registered home address is more than 100 km from campus |

## Course catalogue

Every course is 3 credit hours unless stated otherwise.

**Computer Science (CSC)**

| Code | Title | Credits |
|---|---|---|
| CSC 111 | Programming I | 4 |
| CSC 113 | Programming II | 4 |
| CSC 212 | Data Structures | 3 |
| CSC 220 | Computer Organization | 3 |
| CSC 227 | Operating Systems | 3 |
| CSC 281 | Discrete Mathematics | 3 |
| CSC 311 | Design and Analysis of Algorithms | 3 |
| CSC 361 | Computer Networks | 3 |
| CSC 380 | Database Systems | 3 |

**Software Engineering (SWE)**

| Code | Title | Credits |
|---|---|---|
| SWE 211 | Introduction to Software Engineering | 3 |
| SWE 312 | Software Requirements Engineering | 3 |
| SWE 321 | Software Architecture and Design | 3 |
| SWE 333 | Software Quality Assurance | 3 |
| SWE 381 | Software Testing | 3 |
| SWE 434 | Software Project Management | 3 |
| SWE 455 | DevOps and Continuous Delivery | 3 |
| SWE 498 | Graduation Project I | 3 |
| SWE 499 | Graduation Project II | 3 |

**Data Science and Artificial Intelligence (DSA)**

| Code | Title | Credits |
|---|---|---|
| DSA 201 | Introduction to Data Science | 3 |
| DSA 311 | Machine Learning | 3 |
| DSA 321 | Deep Learning | 3 |
| DSA 331 | Big Data Engineering | 3 |
| DSA 341 | Natural Language Processing | 3 |
| DSA 351 | Data Visualization | 3 |

**Cybersecurity (CYS)**

| Code | Title | Credits |
|---|---|---|
| CYS 241 | Fundamentals of Cybersecurity | 3 |
| CYS 331 | Network Security | 3 |
| CYS 341 | Cryptography | 3 |
| CYS 351 | Digital Forensics | 3 |
| CYS 361 | Secure Software Development | 3 |

**Supporting courses**

| Code | Title | Credits |
|---|---|---|
| MATH 106 | Calculus I | 3 |
| MATH 107 | Calculus II | 3 |
| STAT 324 | Probability and Statistics | 3 |
| ENG 101 | English Language I | 3 |
| ENG 102 | English Language II | 3 |
| ISL 100 | Islamic Culture | 2 |
