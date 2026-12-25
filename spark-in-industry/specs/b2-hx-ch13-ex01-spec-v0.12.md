# b2-hx-ch13-ex01 — Define and run the job with parameters (guided)
## 1. Identity
b2-hx-ch13-ex01 · Book 2 Chapter 13 · Guided · Verification: Colab model: the job defined as a file and run by the Chapter 6 runner; platform lab with Databricks jobs, pending real platform run.
## 2. Objective
Write job_def.py, define the job, run it with parameters, pass task values, retry, do Section 13.6, and write the job note.
## 3. Brief
The Monday run now has four steps: ingest the week's files, apply the CDC feed, build the weekly pack, and publish it. They must run in order. One Monday, the published pack was empty. The run was marked successful.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch13/job_def.py with load_job(path), validate(job), resolve_params(job, given) and order(job).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: J0 Definition valid: Tasks, dependencies and parameters are valid; no cycles; J1 Order: Tasks run after their dependencies succeed; J2 Parameters: Each task receives the resolved parameters; J3 Task values: Values passed between tasks are recorded; J4 Retries: Retries are recorded, and outputs remain correct; J5 Run results: The run log shows each task's final state
## 6. Acceptance
Completed module passes J0, J1, J2, J3, J4, J5; a rerun gives the same results; Section 13.6 experiments recorded with predictions; the chapter note written; evidence returned as listed below.
## 7. Expected-evidence lines
J0 PASS; J1 PASS; J2 PASS; J3 PASS; J4 PASS; J5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Databricks jobs): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch13 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch13/ex02/job-definition.json` | 29 | 422 | `2628a5672c826fd6c4e2861bf483fd2206f540632f7cf05aea20400219347f1a` |
| `b2-ch13/job-definition.json` | 34 | 489 | `2da708290c6d4d8bcf06980fd5d31e9c8d25e0154df419369b3d195d954d0bc2` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| task order | `["ingest", "cdc_apply", "build_pack", "publish"]` |
| parameters | `{"environment": "dev", "week_start": "2026-03-30"}` |
| retries | `{"cdc_apply": 1}` |
| normal: dependencies that name a missing task | `[]` |
| normal: publish depends on | `["build_pack"]` |
| ex02: publish depends on | `[]` |
| ex02: publish waits for no task, so it can run before build_pack | `true` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
