---
doc_id: SWE-CRS-001
version: v2.1
title: Software Engineering Core Course Descriptions
department: Department of Software Engineering
author_unit: Curriculum Committee
doc_type: course_description
language: en
effective_date: 2024-09-01
review_date: 2027-09-01
render_as: docx
---

# Software Engineering Core Course Descriptions

Document SWE-CRS-001, version v2.1, describes the nine core SWE courses of study plan SWE-PLN-001.

## Summary table

| Code | Credit Hours |
|---|---|
| SWE 211 | 3 |
| SWE 312 | 3 |
| SWE 321 | 3 |
| SWE 333 | 3 |
| SWE 381 | 3 |
| SWE 434 | 3 |
| SWE 455 | 3 |
| SWE 498 | 3 |
| SWE 499 | 3 |
| **Block total** | **27** |

## Course descriptions

### SWE 211 Introduction to Software Engineering

**Credit hours:** 3 | **Prerequisites:** CSC 113

Introduces the discipline of software engineering and the activities that turn a problem statement into a working system. Students study process models including waterfall, incremental and agile approaches, then practise requirements gathering, effort estimation, configuration management and modelling with UML. A small team project runs across the semester so that students experience version control, peer review and iteration planning in a realistic setting rather than through isolated exercises.

- Compare software process models and select one for a project.
- Produce UML use case and class models from a brief.
- Work in a team using version control and peer review.

### SWE 312 Software Requirements Engineering

**Credit hours:** 3 | **Prerequisites:** SWE 211

Covers the elicitation, analysis, specification and validation of software requirements. Students learn interview and workshop techniques, scenario and use case modelling, and the writing of testable functional and non functional requirements. The course treats traceability, prioritisation methods such as MoSCoW, and formal change control. Assessment centres on a complete software requirements specification produced for an external stakeholder and reviewed for ambiguity, conflict and completeness.

- Apply elicitation techniques to capture stakeholder needs.
- Write unambiguous and testable functional and non functional requirements.
- Maintain traceability between requirements, design elements and test cases.

### SWE 321 Software Architecture and Design

**Credit hours:** 3 | **Prerequisites:** SWE 312, SWE 226

Examines how architectural decisions shape the quality attributes of a system. Topics include layered, client server, microservice and event driven styles, tactics for performance, availability and modifiability, design patterns, and the documentation of architecture through complementary views. Students evaluate a candidate architecture against quality scenarios, refine it, and then translate the accepted architecture into detailed component and interface designs supported by generated diagrams.

- Select an architectural style that satisfies stated quality attributes.
- Document an architecture using several complementary views.
- Apply design patterns to reduce coupling in a component design.

### SWE 333 Software Quality Assurance

**Credit hours:** 3 | **Prerequisites:** SWE 312

Presents quality assurance as a planned activity spanning the whole life cycle rather than a final inspection. Students study quality models, review and inspection techniques, defect classification schemes, process standards such as ISO and CMMI, and the collection of product and process metrics. The course also treats audit planning, root cause analysis and the preparation of a quality assurance plan for a live departmental project.

- Prepare a quality assurance plan for a software project.
- Conduct a formal inspection and classify the defects found.
- Interpret product and process metrics to guide improvement.

### SWE 381 Software Testing

**Credit hours:** 3 | **Prerequisites:** SWE 321

Develops systematic skills in verifying software behaviour. Students derive test cases using equivalence partitioning, boundary value analysis, decision tables and control flow criteria, then measure structural coverage. The course covers unit, integration, system and acceptance levels, regression suites, test doubles and automated execution inside a build pipeline. Laboratory work applies an industry testing framework and a defect tracker to an existing code base.

- Derive test cases from specifications and from code structure.
- Automate a regression suite and report structural coverage.
- Log, triage and verify defects using a tracking tool.

### SWE 434 Software Project Management

**Credit hours:** 3 | **Prerequisites:** SWE 312

Addresses the planning and control of software projects. Students practise scope definition, work breakdown, effort and cost estimation with function points and COCOMO style models, scheduling with critical path and burndown techniques, and risk identification and response planning. The course compares plan driven governance with agile approaches to teams, contracts and reporting, closing with earned value tracking of a simulated multi team project.

- Build a work breakdown structure and schedule for a project.
- Estimate effort and cost using at least two techniques.
- Track progress and risk with earned value reporting.

### SWE 455 DevOps and Continuous Delivery

**Credit hours:** 3 | **Prerequisites:** SWE 381

Studies the practices that shorten the path from commit to production. Topics include trunk based development, build automation, continuous integration and delivery pipelines, containerisation, infrastructure as code, configuration management, release strategies such as blue green and canary, and observability through logging, metrics and tracing. Students build and then operate a pipeline that tests, packages and deploys a service to a cloud target.

- Construct a continuous integration and delivery pipeline.
- Provision a reproducible environment using infrastructure as code.
- Instrument a service and diagnose failures from telemetry.

### SWE 498 Graduation Project I

**Credit hours:** 3 | **Prerequisites:** SWE 321, 100 credit hours completed

The first half of the capstone sequence. Teams of two to four students select a supervised problem, survey related work, agree the scope with a stakeholder, and deliver a requirements specification, an architecture document, a project plan and a working prototype. Progress is assessed at two milestone reviews and through a public presentation held in the final teaching week of the semester.

- Scope a substantial problem and justify the chosen approach.
- Produce requirements, architecture and planning documents to professional standard.
- Present and defend project progress before a review panel.

### SWE 499 Graduation Project II

**Credit hours:** 3 | **Prerequisites:** SWE 498

Completes the capstone sequence, bringing the graduation project total to 6 credit hours. Teams implement, test and deploy the system specified in SWE 498 while maintaining the quality plan and test suite agreed earlier. Deliverables are the working system, user and maintenance documentation, a final report, and a public defence before an examining panel drawn from the department and from industry.

- Implement and validate a complete system against its specification.
- Produce user and maintenance documentation for a delivered product.
- Defend design and implementation decisions before an examining panel.
