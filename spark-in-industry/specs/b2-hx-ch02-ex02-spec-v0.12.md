# b2-hx-ch02-ex02 — The fallback to a personal token (independent break-fix)
## 1. Identity
b2-hx-ch02-ex02 · Book 2 Chapter 2 · Independent break-fix · Verification: Colab model; platform lab pending real platform run.
## 2. Objective
Find two faults: a configuration fallback that reads a personal token (teaching fake) stored in the repository, and a denied write that is caught and logged as a warning while the run reports success.
## 3. Brief
Governance review found a token in the repository; a failed publish was reported as success.
## 4. Starter intent
ex01 solution plus a config with a fallback to a committed fake token when the service identity is unset, and a try/except around the gold write that turns DENY into a warning.
## 5. Expected starter behavior (design intent)
Secret scan reports the fake token file; with the service identity unset the job runs as the personal identity (A1 FAIL); denied write gives exit 0 (A5 FAIL).
## 6. Learner task
Diagnose from decision log, run output and scan; remove the fallback and the committed token; fail when the service identity is missing; let a denial fail the run.
## 7. Acceptance
Starter shows both symptoms; fixed run passes A1–A6; secret scan finds 0; diagnosis names both faults.
## 8. Expected-evidence lines
SECRET SCAN findings=<n> file=<path>; JOB IDENTITY <personal> (starter); DENIED WRITE continued exit=0 (starter); fixed: SECRET SCAN findings=0; DENIED WRITE stopped run; VERIFY OK.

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
