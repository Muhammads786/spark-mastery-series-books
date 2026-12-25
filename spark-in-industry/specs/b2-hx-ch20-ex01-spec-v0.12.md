# b2-hx-ch20-ex01 — Write the job wrapper and catalog mapping, and compare outputs (guided)
## 1. Identity
b2-hx-ch20-ex01 · Book 2 Chapter 20 · Guided · Verification: Colab: a Glue-style job wrapper calling the unchanged Book 1 transformations with AWS configuration; platform lab on AWS Glue, pending real platform run.
## 2. Objective
Write glue_wrapper.py, resolve parameters, run the unchanged transformation with AWS configuration, compare with the reference pack, write and check the catalog mapping, do Section 20.6, and write the AWS job and catalog note.
## 3. Brief
The partner has seen where the data would live and who could read it. Now it wants the weekly pack produced by its own AWS service, AWS Glue. "Fine," says Arun, "as long as the numbers are the same." Ravi adds: "The transformation stays the Book 1 code. Glue runs it, with parameters that say where to read and write." After a trial, one run produced an empty pack. The job had read a default path instead of the week's landing prefix.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch20/glue_wrapper.py with resolve_params(definition, supplied), resolve_paths(mapping, params) and run(params), which calls the unchanged transformations.
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: G0 Parameters resolved: Every parameter the script reads is supplied, with no silent default; G1 Code unchanged: The transformation files have their Book 1 SHA-256 values; G2 Same outputs: The pack's tables and manifest equal the reference pack by row counts and SHA-256; G3 Catalog mapping: Each table maps to a database, table name and location under the mapped zones; G4 Rerun: A second run leaves the same outputs; G5 Role: The job definition names the job role from Chapter 19, not keys
## 6. Acceptance
Completed module passes G0, G1, G2, G3, G4, G5; a rerun gives the same results; Section 20.6 experiments recorded with predictions; the chapter deliverable written; evidence returned as listed below.
## 7. Expected-evidence lines
G0 PASS; G1 PASS; G2 PASS; G3 PASS; G4 PASS; G5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Glue jobs and the Glue Data Catalog): a real lab on the author's registered accounts (AWS), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch20 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch20/catalog-mapping.csv` | 3 | 220 | `f57c4bfdd8342341caeb487fbc55c63a298538580ff38e88eb5875adc7a1614c` |
| `b2-ch20/ex02/glue-job-definition.json` | 11 | 344 | `67e2bbd522f3f7c02db3edb4b436381497e7d8f102aa02b605a30e32240f18c6` |
| `b2-ch20/glue-job-definition.json` | 11 | 316 | `b3d888cea9653d4cd2a04ca0eab0648fd25dde16286377a2609b36215484db72` |
| `b2-ch20/script-parameters.json` | 16 | 223 | `c9826a8959c1310ac519c19dbc75c46cb406225af8c44373fff8f95a7a1bb21f` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| normal: parameters the script reads that the job does not pass | `[]` |
| normal: arguments passed that the script does not read | `[]` |
| normal: resolved arguments | `{"--INPUT_PREFIX": "s3://healix-lake-prod/landing/", "--OUTPUT_PREFIX": "s3://healix-lake-prod/gold/", "--WEEK_START": "2026-03-30"}` |
| ex02: parameters the script reads that the job does not pass | `["--INPUT_PREFIX"]` |
| ex02: arguments passed that the script does not read | `["--INPUT_PATH"]` |
| ex02: resolved arguments | `{"--INPUT_PATH": "s3://healix-lake-prod/landing/", "--OUTPUT_PREFIX": "s3://healix-lake-prod/gold/", "--WEEK_START": "2026-03-30"}` |
| catalog mapping rows | `3` |
| catalog tables and locations | `[["healix_gold.quarantine", "s3://healix-lake-prod/gold/quarantine/"], ["healix_gold.weekly_pack", "s3://healix-lake-prod/gold/weekly_pack/"], ["healix_silver.appointments", "s3://healix-lake-prod/silver/appointments/"]]` |
| catalog locations all under the prod bucket | `true` |

Pending (not fixed values):

- output hashes of the Glue-written pack — written by Spark on Glue; recorded from the run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
