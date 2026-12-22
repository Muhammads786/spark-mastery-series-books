# b2-hx-ch29-ex01 — Diagnose and recover F1 and F2 (guided)
## 1. Identity
b2-hx-ch29-ex01 · Book 2 Chapter 29 · Guided · Verification: Colab for F1 and F2; Colab model for F3 and F4; platform lab for the deployed pipeline's incidents, pending real platform run.
## 2. Objective
Write incidents_data.py, diagnose and recover F1 and F2, prove outputs and cleanup, do Section 29.6, and write the records.
## 3. Brief
Four alerts arrive in one morning. The nightly extract failed its schema check. The appointments table has duplicate appointments. The job failed with an access error. And prod shows dev data. Each incident must be diagnosed, recovered, proved and cleaned up, with a record.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch29/incidents_data.py with diagnose(incident_dir), recover(incident_dir) and record(incident_dir) for F1–F4.
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: F1 diagnosed: Schema change identified: column renamed, added or missing; F1 recovered: Extract handled by mapping or quarantine; outputs match expected; F2 diagnosed: Duplicate change records identified; F2 recovered: Duplicates removed; table state matches expected; F3 diagnosed: Removed permission identified; F3 recovered: Permission restored through review; job succeeds; F4 diagnosed: Prod target pointing at dev catalog identified; F4 recovered: Target corrected; prod outputs match expected; cleanup done
## 6. Acceptance
Completed module passes F1 diagnosed, F1 recovered, F2 diagnosed, F2 recovered, F3 diagnosed, F3 recovered, F4 diagnosed, F4 recovered; a rerun gives the same results; Section 29.6 experiments recorded with predictions; the chapter deliverable written; evidence returned as listed below.
## 7. Expected-evidence lines
F1 diagnosed PASS; F1 recovered PASS; F2 diagnosed PASS; F2 recovered PASS; F3 diagnosed PASS; F3 recovered PASS; F4 diagnosed PASS; F4 recovered PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (proposed folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (incidents on the deployed pipeline): a real lab on the author's registered accounts (the deployed pipeline on Databricks, and the clouds where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch29 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.11, reviewed against the v0.9 chapters and fixtures. Staging waits for the decisions listed in STAGING-READINESS-v0.11.md. No code written or run.

## Fixtures and expected values (v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.9.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch29/F1-schema-change.csv` | 1 | 143 | `f7b0e8b0e4097a52ddce89a97fc2c53c48466671799b0b2a216dc331cd1aa8e3` |
| `b2-ch29/F2-cdc-duplicates.csv` | 3 | 134 | `c71a525efa2da4aecd3483af582120045e95fe875be7e697cfcab091c245f3ab` |
| `b2-ch29/F3-policy.json` | 21 | 370 | `99d994a531d9009817f713099120785f98cb50dd394e64e287fef089b380bb77` |
| `b2-ch29/F4-deployment.json` | 4 | 50 | `5dc94a07b841862294ac428473752827e35cb1050942fd9c542d22373bd87167` |
| `b2-ch29/expected-diagnoses.json` | 6 | 142 | `eb016366ef0af9cca7d6b0f6055016440eca809c3bbb08dc982f851e406723e3` |
| `inputs/ch34/extract-2026-03-29.csv` | 175 | 14296 | `ca27b1fd844ebcac8ac35cd2ea0e5e1b4b619843b2b4bac9ab100fc83705b5bd` |
| `inputs/ch34/extract-2026-03-30.csv` | 27 | 2356 | `c36911b6cd1fd8116bd5ae08e7ee675b5b325cc001428e53d83fcad266816df7` |
| `inputs/ch34/extract-2026-03-31.csv` | 34 | 2964 | `4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340` |
| `inputs/ch34/extract-2026-04-01.csv` | 29 | 2530 | `93692aa9ea20001eac3fd022235f56fe1557fe4b43e6dceeec528a1975902513` |
| `inputs/ch34/extract-2026-04-02.csv` | 33 | 2880 | `0a3034ac8418bca369dff95ad8522e7ab17f4e2b5f5b86a0a6c8de318249e8d4` |
| `inputs/ch34/extract-2026-04-03.csv` | 29 | 2513 | `5089fad8623c7cb46f0d2cf4cf95b1ba3e641df7171e4676c23023a9d3fed147` |
| `inputs/ch34/extract-2026-04-04.csv` | 33 | 2873 | `6411e4365bd3926d764bb19b53d2199be031bf151e1ea37763b734a0df9e463c` |
| `inputs/ch34/extract-2026-04-05.csv` | 22 | 1940 | `608b840b6eb8f292eab5da8902405cdff5598cd7ed22d2b0804ff8bed6b54a22` |
| `inputs/ch34/facilities.csv` | 4 | 226 | `1f6b1e7ba61df157eee0a30a90a3eb81e51b2f540d5f85cdbbf7dce07983a645` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| Book 1 extract header | `["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence", "extracted_at_utc"]` |
| F1 header | `["appointment_id", "patient_id", "facility_code", "scheduled_start_utc", "status", "source_sequence"]` |
| F1 header differs from Book 1 extract header: missing / extra | `[["extracted_at_utc"], []]` |
| F2 rows / distinct (appointment_id, seq) | `[3, 2]` |
| F2 duplicated keys | `[["A12-002", "202"]]` |
| F3 removed grant absent from remaining grants | `true` |
| F3 remaining grants | `[["bronze/appointments/", "read"], ["gold/weekly_pack/", "write"], ["silver/appointments/", "write"]]` |
| F3 job needs list on bronze (Chapter 2 normal request) | `["bronze/appointments/", "list"]` |
| F4 target / catalog, catalog matches target | `["prod", "healix_dev", false]` |
| expected diagnoses (fixture's own labels) | `{"F1": "schema change in extract", "F2": "duplicate change records", "F3": "permission removed", "F4": "prod target points at dev"}` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
