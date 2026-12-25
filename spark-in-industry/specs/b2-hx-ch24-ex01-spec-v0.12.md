# b2-hx-ch24-ex01 — Write the Synapse versus Fabric note and the Azure migration report (guided)
## 1. Identity
b2-hx-ch24-ex01 · Book 2 Chapter 24 · Guided · Verification: Colab model: the note and report generated on the template and checked; platform lab on Azure Synapse or Fabric, pending real platform run.
## 2. Objective
Write azure_report.py, compare outputs, check sources, fill the template, do Section 24.6, and write the note and report.
## 3. Brief
The Azure partner wants a written recommendation: Synapse or Fabric. It also wants the migration report. A draft note says that one service is being retired, but gives no source or date. Arun: "If we tell a partner that, we need to show where it comes from and when we read it."
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch24/azure_report.py with compare(outputs, reference), check_sources(document, sources), fill_template(data) and check_report(report).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: V0 Reference identified: The reference pack is named with track, week and SHA-256; V1 Same outputs: Outputs equal the reference; V2 Template complete: Every section is filled; V3 Sources: Every platform fact cites a source and an as-of date, or is marked to verify; V4 No invented prices: Cost discussed as drivers; V5 Recommendation justified: The recommendation gives reasons from the comparison
## 6. Acceptance
Completed module passes V0, V1, V2, V3, V4, V5; a rerun gives the same results; Section 24.6 experiments recorded with predictions; the chapter deliverable written; evidence returned as listed below.
## 7. Expected-evidence lines
V0 PASS; V1 PASS; V2 PASS; V3 PASS; V4 PASS; V5 PASS; VERIFY OK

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
