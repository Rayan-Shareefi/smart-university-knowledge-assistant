---
doc_id: CYS-CRS-001
version: v1.2
title: Cybersecurity Course Descriptions
department: Department of Cybersecurity
author_unit: Curriculum Committee
doc_type: course_description
language: en
effective_date: 2024-09-01
review_date: 2027-09-01
render_as: md
---

# Cybersecurity Course Descriptions

Document CYS-CRS-001, version v1.2, holds the approved descriptions of the five catalogue courses of the Department of Cybersecurity at Najd University. Each course carries 3 credit hours, so the block described here is worth 15 credit hours in total. All five courses are open as major electives to students of the other departments in the College of Computing and Information Sciences.

## Summary table

| Code | Title | Credit Hours | Prerequisites |
|---|---|---|---|
| CYS 241 | Fundamentals of Cybersecurity | 3 | CSC 361 |
| CYS 331 | Network Security | 3 | CYS 241 |
| CYS 341 | Cryptography | 3 | CYS 241, CSC 281 |
| CYS 351 | Digital Forensics | 3 | CYS 241, CSC 227 |
| CYS 361 | Secure Software Development | 3 | CYS 241, SWE 211 |

## Course descriptions

### CYS 241 Fundamentals of Cybersecurity

**Credit hours:** 3 | **Prerequisites:** CSC 361

The gateway course for the whole cybersecurity block. Students learn the confidentiality, integrity and availability model, threat modelling with attacker profiles and attack trees, risk assessment, and the main families of control: identification, authentication, authorisation, auditing and recovery. The course surveys malware classes, social engineering, access control models and security governance frameworks, and it introduces the Saudi regulatory landscape for the protection of personal and critical national data.

- Build a threat model for a small system using attack trees.
- Rank identified risks by likelihood and by business impact.
- Select technical and administrative controls to mitigate a stated risk.
- Explain the legal duties attaching to the handling of personal data.

### CYS 331 Network Security

**Credit hours:** 3 | **Prerequisites:** CYS 241

Studies the defence of networked infrastructure. Topics include attacks on the protocol stack such as spoofing, poisoning, hijacking and denial of service, firewall architectures and rule design, network address translation, virtual private networks, transport layer security, wireless security, segmentation, and intrusion detection and prevention. Laboratory sessions run a monitored range in which students alternate between attacking a target network and hardening it, then write an incident report.

- Analyse captured traffic to identify an attack in progress.
- Design a firewall and segmentation policy for a small enterprise.
- Configure a virtual private network and a transport layer security endpoint.
- Tune an intrusion detection sensor to reduce false positive volume.

### CYS 341 Cryptography

**Credit hours:** 3 | **Prerequisites:** CYS 241, CSC 281

Develops the mathematics and the engineering of modern cryptography. Topics include number theory and finite fields, symmetric ciphers and modes of operation, hash functions and message authentication codes, public key systems including RSA and elliptic curve constructions, key exchange, digital signatures, certificate hierarchies and random number generation. The course stresses correct use over invention and examines well documented failures caused by misused primitives and poor key management.

- Apply number theoretic results to public key constructions.
- Choose a cipher, mode and key length appropriate to a stated need.
- Verify a certificate chain and describe how trust is established.
- Identify implementation errors that undermine a sound algorithm.

### CYS 351 Digital Forensics

**Credit hours:** 3 | **Prerequisites:** CYS 241, CSC 227

Covers the disciplined recovery and interpretation of digital evidence. Students study evidence handling and chain of custody, forensic imaging and write blocking, file system structures and the recovery of deleted content, memory acquisition and analysis, log and timeline reconstruction, mobile device extraction, and anti forensic techniques. Assessment includes a full case exercise in which each student examines a prepared disk image and writes a report suitable for a disciplinary hearing.

- Acquire a forensically sound image and verify it by hash.
- Recover deleted artefacts from a file system and document the method.
- Reconstruct an incident timeline from system and application logs.
- Write an evidence report that would withstand procedural challenge.

### CYS 361 Secure Software Development

**Credit hours:** 3 | **Prerequisites:** CYS 241, SWE 211

Places security controls inside the software life cycle rather than after it. Topics include abuse case analysis, secure design principles such as least privilege and fail safe defaults, input validation, injection and cross site scripting defences, memory safety, authentication and session management, secret storage, dependency and supply chain risk, and the use of static and dynamic analysis tools within a build pipeline. Students remediate a deliberately vulnerable application.

- Derive abuse cases from a set of functional requirements.
- Apply secure coding practice to eliminate injection vulnerabilities.
- Integrate static and dynamic analysis tools into a build pipeline.
- Assess and reduce the risk carried by third party dependencies.

## Delivery notes

Every course above is delivered across 15 teaching weeks with two lecture hours and two laboratory hours per week. Assessment follows the college rule of 30 percent coursework, 30 percent midterm examination and 40 percent final examination. Laboratory work in CYS 331 and CYS 351 is performed only on the isolated departmental range, and students sign an acceptable use undertaking before the first session. Questions about this document should be addressed to the Curriculum Committee of the Department of Cybersecurity, quoting CYS-CRS-001 v1.2.
