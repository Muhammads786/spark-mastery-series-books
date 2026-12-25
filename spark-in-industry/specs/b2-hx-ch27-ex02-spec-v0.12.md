# b2-hx-ch27-ex02 — The totals-only reconciliation (independent break-fix)
## 1. Identity
b2-hx-ch27-ex02 · Book 2 Chapter 27 · Independent break-fix · Verification: Colab model: a reconciliation between the pack and a warehouse-style copy, with mismatches listed; platform lab on Google Cloud BigQuery, pending real platform run.
## 2. Objective
A reconciliation compares totals only and misses swapped clinic values. Diagnose it, compare by key, list mismatches, and prove W2–W4.
## 3. Brief
The partner's analysts read from BigQuery and want proof that it matches the weekly pack. A reconciliation reported that totals match. Lena then found that two clinics' figures were swapped in the warehouse copy.
## 4. Starter intent
Starter includes the faulty copy: ex02 reconciliation copy — A reconciliation that compares totals only. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A reconciliation compares totals only and misses swapped clinic values. Diagnose it, compare by key, list mismatches, and prove W2–W4.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch27-ex02, read what the reconciliation compared. If it compared totals only, compare by key yourself. If keys differ while totals match, the totals-only comparison missed it. The fix compares by key and checksums, and lists mismatches.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (W0, W1, W2, W3, W4, W5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: W0 PASS; W1 PASS; W2 PASS; W3 PASS; W4 PASS; W5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (BigQuery reconciliation): a real lab on the author's registered accounts (Google Cloud), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch27 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch27/ex02/reconciliation.json` | 3 | 30 | `b53a37d6185c1b6bba57fc4fdef24867e119f9ee9e27e85c20cb50081680df2c` |
| `b2-ch27/pack.csv` | 4 | 105 | `7b18c53dfcddd837f0122e1ac1320a55a64cfcb2657f5abb71e3ff7b9e68b157` |
| `b2-ch27/warehouse-copy.csv` | 4 | 105 | `3ab544f5112b3a03743207899311b824ad16aa128c7c806860d5228fa908bf7d` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| pack total attended / warehouse total attended | `[110, 110]` |
| totals-only reconciliation finds a difference | `false` |
| by-key reconciliation: mismatched rows (clinic, week, pack, warehouse) | `[["HX-BLK", "2026-03-30", 30, 25], ["HX-BNE", "2026-03-30", 25, 30]]` |
| by-key reconciliation: matching rows | `2` |
| keys only in one side | `[]` |
| ex02 method | `"totals only"` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
