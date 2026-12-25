# b2-hx-ch02-ex01 — Give the weekly job its own identity and prove its limits (guided)
## 1. Identity
b2-hx-ch02-ex01 · Book 2 Chapter 2 · Guided build · Verification: Colab model (policy model); platform identities not run.
## 2. Objective
Define svc-healix-weekly with least-privilege grants; show allowed and denied actions with rules; show a denied write stopping the job; scan for secrets. Carries the Part 1 gate.
## 3. Brief
The job runs under an engineer's personal login that can read every table; it stopped when the engineer went on leave.
## 4. Starter intent
policy.py skeleton (load_policy, decide, write_decision_log) raising NotImplementedError; fixtures identities.json, roles.json, resources.json, requests-normal.json, requests-denied.json; application healix_access.py staged.
## 5. Policy rule
Explicit deny wins; else allow; else default deny.
## 6. Acceptance checks
A0 policy valid; A1 job runs as a service identity; A2 no personal credential and clean secret scan; A3 all needed actions ALLOW; A4 all denied requests DENY with rule; A5 denied write ends run non-zero, nothing published; A6 grants equal the needed set. Starter fails; solution passes.
## 7. Negative cases
2a extra grant (A6 FAIL); 2b default allow (missing grant not caught); 2c user identity (A1 FAIL); 2d caught denial (A5 FAIL).
## 8. Expected-evidence lines
DECISION identity=<id> resource=<r> action=<a> decision=ALLOW|DENY rule=<rule>; SUMMARY allow=<n> deny=<n>; DENIED WRITE stopped run exit=<nonzero>; SECRET SCAN findings=0; JOB IDENTITY svc-healix-weekly kind=service; VERIFY OK.

## Environment and evidence
- Official test environment: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

- Platform labs: real labs on the author's registered accounts (Databricks, AWS, Azure, GCP), pending real platform run. Workbook screenshots and platform outputs stay marked pending until then; no platform result is presented as verified.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch02/ex02/README.md` | 1 | 128 | `516af92a16d6794a507157daec1149721ccc22d5c5319d0d8e9b91960c83d9aa` |
| `b2-ch02/ex02/job-config.json` | 5 | 109 | `0699a536a41899d766d980c732edda41eaf2340b2a642e72be1f7d01b4676785` |
| `b2-ch02/identities.json` | 39 | 598 | `3d9f9c3b66fff8e123572b3cf442424054e39fbd4c258d2a54aea5a280a62387` |
| `b2-ch02/requests-denied.json` | 24 | 476 | `1c709a27534d3b5b5e24ad62ef211150e3b7e314cf94827632213c709af61e06` |
| `b2-ch02/requests-normal.json` | 29 | 607 | `b080de53b64bd8b533d760af423c2dbad923d8ecac5fb775502424fa458ac5af` |
| `b2-ch02/resources.json` | 24 | 380 | `e424c893c4c1c6fefd2359abcd27c1f5e83f16cc3b7fdd5b42946fa8f0cd868f` |
| `b2-ch02/roles.json` | 89 | 1724 | `49847f49d4d03591bc3a49b124d30c51720203dbe99b5e7ecf46bb7844b974af` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| requests-normal: svc-healix-weekly list bronze/appointments/ | `"ALLOW (weekly-pack-job)"` |
| requests-normal: svc-healix-weekly read bronze/appointments/ | `"ALLOW (weekly-pack-job)"` |
| requests-normal: svc-healix-weekly write silver/appointments/ | `"ALLOW (weekly-pack-job)"` |
| requests-normal: svc-healix-weekly read silver/appointments/ | `"ALLOW (weekly-pack-job)"` |
| requests-normal: svc-healix-weekly write gold/weekly_pack/ | `"ALLOW (weekly-pack-job)"` |
| requests-denied: svc-healix-weekly write landing/ | `"DENY (zone-rule-landing-immutable)"` |
| requests-denied: svc-healix-weekly read silver/patients/ | `"DENY (default deny)"` |
| requests-denied: svc-healix-weekly delete gold/weekly_pack/ | `"DENY (default deny)"` |
| requests-denied: svc-healix-weekly write bronze/appointments/ | `"DENY (default deny)"` |
| A6 grants held by svc-healix-weekly | `[["bronze/appointments/", "list"], ["bronze/appointments/", "read"], ["gold/weekly_pack/", "write"], ["silver/appointments/", "read"], ["silver/appointments/", "write"]]` |
| A6 grants equal the needed set | `true` |
| ex02 secret scan finds teaching token | `true` |
| normal policy files contain no token | `false` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
