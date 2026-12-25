# b2-hx-ch13-ex02 — The missing dependency (independent break-fix)
## 1. Identity
b2-hx-ch13-ex02 · Book 2 Chapter 13 · Independent break-fix · Verification: Colab model: the job defined as a file and run by the Chapter 6 runner; platform lab with Databricks jobs, pending real platform run.
## 2. Objective
A missing dependency let publishing run before the pack was built. Diagnose it from the run log and definition, fix it, and prove J1 and J5.
## 3. Brief
The Monday run now has four steps: ingest the week's files, apply the CDC feed, build the weekly pack, and publish it. They must run in order. One Monday, the published pack was empty. The run was marked successful.
## 4. Starter intent
Starter includes the faulty copy: ex02 definition — A definition missing the dependency from build_pack to publish. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch13-ex02, read the run log and note the order in which tasks started and finished. If publish started before build_pack succeeded, look at the definition's dependencies. A missing dependency from build_pack to publish is the cause. The fix adds it.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (J0, J1, J2, J3, J4, J5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: J0 PASS; J1 PASS; J2 PASS; J3 PASS; J4 PASS; J5 PASS; VERIFY OK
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
