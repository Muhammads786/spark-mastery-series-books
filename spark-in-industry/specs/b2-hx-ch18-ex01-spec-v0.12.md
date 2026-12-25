# b2-hx-ch18-ex01 — Build the checks and the runbook (guided)
## 1. Identity
b2-hx-ch18-ex01 · Book 2 Chapter 18 · Guided · Verification: Colab for the checks and report; platform lab for run history and alerts on Databricks, pending real platform run. System tables: to verify.
## 2. Objective
Write monitor.py, build checks, raise alerts, write the runbook, do Section 18.6, and collect Part 2 gate evidence.
## 3. Brief
The Monday pack was missing, and nobody noticed until Tuesday afternoon, when a clinic manager asked for it. The run had failed early on Monday. Arun asks for checks that notice a missing or failed pack on Monday morning, and a runbook that says what to do.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch18/monitor.py with check_freshness(outputs, expected_week), check_counts(...), check_failures(logs) and alerts(...).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: Q0 Inputs valid: Run logs and outputs readable; Q1 Freshness: The expected week's pack exists; Q2 Row counts: Counts within expected values; Q3 Failures: Failed runs are detected; Q4 Missed run: A missed run raises an alert; Q5 Tuning evidence: Tuning claims cite plans and file counts
## 6. Acceptance
Completed module passes Q0, Q1, Q2, Q3, Q4, Q5; a rerun gives the same results; Section 18.6 experiments recorded with predictions; the chapter note written; evidence returned as listed below.
## 7. Expected-evidence lines
Q0 PASS; Q1 PASS; Q2 PASS; Q3 PASS; Q4 PASS; Q5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (monitoring on Databricks): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch18 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch18/ex02/freshness-check.json` | 4 | 76 | `174121fe7bdbb87443598c5f710e5a4b7657f3660e2cd91212d028e4998a75c9` |
| `b2-ch18/expected-schedule.csv` | 5 | 70 | `7f5a21a9fdbc900b11d14a433766ee0ab8018b1b6758a40d620ef8f46c1254da` |
| `b2-ch18/run-log.csv` | 5 | 312 | `a738f4027ef68098a4411184dcbbd5cbf3725cd0bcac255f466a01f238605727` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| runs in log / scheduled weeks | `[5, 5]` |
| scheduled weeks with a successful run | `["2026-03-16", "2026-03-23", "2026-03-30", "2026-04-06"]` |
| scheduled weeks with no successful run | `["2026-04-13"]` |
| failed runs | `["R3"]` |
| successful runs whose output week differs from scheduled week | `[]` |
| weeks run more than once (retries) | `[["2026-03-30", 2]]` |
| latest successful output week | `"2026-04-06"` |
| ex02 freshness check compares against wrong week | `true` |
| ex02 compared week / current week | `["2026-03-23", "2026-04-06"]` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
