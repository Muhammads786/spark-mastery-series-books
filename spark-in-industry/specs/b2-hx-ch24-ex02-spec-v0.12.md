# b2-hx-ch24-ex02 — The report with an unsourced platform fact (independent break-fix)
## 1. Identity
b2-hx-ch24-ex02 · Book 2 Chapter 24 · Independent break-fix · Verification: Colab model: the note and report generated on the template and checked; platform lab on Azure Synapse or Fabric, pending real platform run.
## 2. Objective
A report cites a platform fact with no source or date. Find it, add the source and date or mark it to verify, and prove V3.
## 3. Brief
The Azure partner wants a written recommendation: Synapse or Fabric. It also wants the migration report. A draft note says that one service is being retired, but gives no source or date. Arun: "If we tell a partner that, we need to show where it comes from and when we read it."
## 4. Starter intent
Starter includes the faulty copy: ex02 note copy — A note citing a platform fact with no source or date. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A report cites a platform fact with no source or date. Find it, add the source and date or mark it to verify, and prove V3.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch24-ex02, list every platform fact in the note. For each, look for a source and an as-of date in the source list. A fact without either, and not marked to verify, is the problem. The fix adds the source and date, or marks the fact to verify, and softens the recommendation if it depended on it.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (V0, V1, V2, V3, V4, V5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: V0 PASS; V1 PASS; V2 PASS; V3 PASS; V4 PASS; V5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Synapse or Fabric on Azure): a real lab on the author's registered accounts (Azure and Microsoft Fabric), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch24 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch24/ex02/note-facts.csv` | 2 | 114 | `4a21ce0a88bbf30b45dfc7bf8f40d208896b2e0ee6c3e7331462a3f1b2e4ad09` |
| `b2-ch24/note-facts.csv` | 2 | 146 | `466ec13a274c7c35acf98c4ab7dd8721ea43eb753ecaedcf64544d06d69d8be2` |
| `b2-ch24/report-template.json` | 11 | 136 | `661a5c20c9caede9a500353b6907f6fd6d6121f65e9ad20af9ff50f7f0c6c903` |
| `b2-ch24/source-list.csv` | 2 | 330 | `90f8d1c8ab2264c5eef64dab15a04f6e9ee74e8cd50ef93b4f53eb47b018fd89` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| normal note: facts / facts without a source in the source list | `[2, []]` |
| normal note: facts marked cited | `["S1", "S2"]` |
| ex02 note: facts without a source in the source list | `["X9"]` |
| ex02 note: facts marked not cited | `["X9"]` |
| note facts whose text matches the source list | `["S1", "S2"]` |
| source list dates read | `["2026-12-22"]` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
