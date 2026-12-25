# b2-hx-ch27-ex01 — Reconcile with the warehouse copy and write the report (guided)
## 1. Identity
b2-hx-ch27-ex01 · Book 2 Chapter 27 · Guided · Verification: Colab model: a reconciliation between the pack and a warehouse-style copy, with mismatches listed; platform lab on Google Cloud BigQuery, pending real platform run.
## 2. Objective
Write reconcile.py, compare totals, by key and checksums, list mismatches, write the report, and do Section 27.6.
## 3. Brief
The partner's analysts read from BigQuery and want proof that it matches the weekly pack. A reconciliation reported that totals match. Lena then found that two clinics' figures were swapped in the warehouse copy.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch27/reconcile.py with compare_totals(a, b), compare_by_key(a, b, keys), checksum(df) and mismatch_list(a, b, keys).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: W0 Inputs valid: Both sides readable with the expected schema; W1 Totals: Totals compared; W2 By key: Values compared per key, such as clinic and week; W3 Checksums: Checksums of canonical rows compared; W4 Mismatch list: Every mismatch listed with key and values; W5 Report: The migration report is complete, with sources for platform facts
## 6. Acceptance
Completed module passes W0, W1, W2, W3, W4, W5; a rerun gives the same results; Section 27.6 experiments recorded with predictions; the chapter deliverable written; evidence returned as listed below.
## 7. Expected-evidence lines
W0 PASS; W1 PASS; W2 PASS; W3 PASS; W4 PASS; W5 PASS; VERIFY OK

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
