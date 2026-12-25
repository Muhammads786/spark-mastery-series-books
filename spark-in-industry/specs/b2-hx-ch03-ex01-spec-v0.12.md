# b2-hx-ch03-ex01 — Write the dependency manifest and check it (guided)
## 1. Identity
b2-hx-ch03-ex01 · Book 2 Chapter 3 · Guided build · Verification: Colab model (allow-list).
## 2. Objective
Write the dependency manifest (storage, catalog, packages, logs; deployment or run time) and check it against an allow-list.
## 3. Brief
Arun asks what the job must reach and whether each is allowed.
## 4. Starter intent
reachability.py skeleton raising NotImplementedError; the completed dependency manifest job-dependencies.json as the reference for the manifest the learner writes (the starter gives the learner a manifest template with missing entries to complete); allow-list.json with placeholder .invalid endpoints.
## 5. Acceptance checks
N0 manifest valid; N1 every run-time dependency allowed; N2 no run-time package download. Starter fails; solution passes.
## 6. Negative cases
3a log sink removed from allow-list (N1 FAIL); 3b install moved to deployment (N2 PASS); 3c misspelled endpoint (FAIL); 3d allow-all list (passes but proves nothing; note required).
## 7. Expected-evidence lines
DEP endpoint=<e> purpose=<p> phase=<runtime|deployment> status=ALLOWED|BLOCKED; SUMMARY allowed=<n> blocked=<n>; RUNTIME DOWNLOADS <n>; VERIFY OK.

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
| `b2-ch03/allow-list.json` | 7 | 112 | `04fb8353328034c51f9a19cea41a6cc07a5f3ed9d5e5bf3d0de3a1cbd0b55e64` |
| `b2-ch03/ex02/job-startup.json` | 11 | 189 | `e35d90be3f762fb65c8784f0c0cf791ba418d9cf86b4d7c9d25b843eeba4af1b` |
| `b2-ch03/job-dependencies.json` | 24 | 458 | `1920c8d2f022b4da59d626f304722fa71edfdf1643df1812d986606e88574281` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| N0 manifest valid | `true` |
| N1 blocked run-time dependencies (normal) | `[]` |
| ex02 blocked start-up download sources | `["packages.example.invalid"]` |
| deployment-phase dependencies not on allow-list (allowed at deployment) | `["packages.example.invalid"]` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
