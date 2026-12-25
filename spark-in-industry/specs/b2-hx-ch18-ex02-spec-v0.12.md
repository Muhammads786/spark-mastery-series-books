# b2-hx-ch18-ex02 — The freshness check on the wrong week (independent break-fix)
## 1. Identity
b2-hx-ch18-ex02 · Book 2 Chapter 18 · Independent break-fix · Verification: Colab for the checks and report; platform lab for run history and alerts on Databricks, pending real platform run. System tables: to verify.
## 2. Objective
A check compares against the wrong week and reports fresh data as stale. Diagnose it, fix the expected week, and prove Q1.
## 3. Brief
The Monday pack was missing, and nobody noticed until Tuesday afternoon, when a clinic manager asked for it. The run had failed early on Monday. Arun asks for checks that notice a missing or failed pack on Monday morning, and a runbook that says what to do.
## 4. Starter intent
Starter includes the faulty copy: ex02 check copy — A freshness check that compares against the wrong week. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch18-ex02, read the freshness check's expected week and the pack's week. If the check expects the wrong week, for example the current week instead of last week, it reports a fresh pack as stale. The fix computes the expected week correctly.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (Q0, Q1, Q2, Q3, Q4, Q5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: Q0 PASS; Q1 PASS; Q2 PASS; Q3 PASS; Q4 PASS; Q5 PASS; VERIFY OK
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
