# b2-hx-ch26-ex01 — Write the wrapper and compare serverless and cluster outputs (guided)
## 1. Identity
b2-hx-ch26-ex01 · Book 2 Chapter 26 · Guided · Verification: Colab: a job wrapper with Google Cloud configuration calling the unchanged Book 1 transformations; platform lab on Google Cloud Managed Service for Apache Spark, pending real platform run.
## 2. Objective
Write gcp_wrapper.py, run both configurations, diff them, compare outputs with the reference, do Section 26.6, and write the note.
## 3. Brief
The Google Cloud partner asks whether to run the weekly pack serverless or on clusters. In a trial, the two runs produced different dates for some appointments. A runtime setting differed between the serverless and cluster configurations.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch26/gcp_wrapper.py with load_config(path), config_diff(a, b), apply_settings(spark, config) and run(config).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: P0 Configuration valid: Each run type's configuration is complete; P1 Code unchanged: Transformation files have their Book 1 SHA-256 values; P2 Same outputs: Each run's pack equals the reference pack by row counts and SHA-256; P3 Config diff: Serverless and cluster configurations differ only in settings that should differ; P4 Runtime settings recorded: Time zone and date parsing settings are recorded for each run; P5 Rerun: A second run leaves the same outputs
## 6. Acceptance
Completed module passes P0, P1, P2, P3, P4, P5; a rerun gives the same results; Section 26.6 experiments recorded with predictions; the chapter deliverable written; evidence returned as listed below.
## 7. Expected-evidence lines
P0 PASS; P1 PASS; P2 PASS; P3 PASS; P4 PASS; P5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Managed Service for Apache Spark, serverless and clusters): a real lab on the author's registered accounts (Google Cloud), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch26 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch26/cluster-config.json` | 6 | 112 | `ad549e3c40709f1b4bf286f66bdc6fee00e927b353ba406dcc4636f25d68e763` |
| `b2-ch26/ex02/cluster-config.json` | 6 | 125 | `25ae50c74adbb3231440a18f180f1d5ef0bdfa46e18b9cd42b9b1ccd30cc4356` |
| `b2-ch26/serverless-config.json` | 5 | 88 | `0b3f28ef8617a50acfc75e33a70c5f36572d4b7c9ab7b835fb37c2d935c63efe` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| settings that differ: serverless vs cluster | `["cluster_size", "run_type"]` |
| settings that differ: cluster vs ex02 cluster | `["session_timezone"]` |
| session timezone serverless / cluster / ex02 | `["UTC", "UTC", "Australia/Sydney"]` |
| ex02 cluster timezone differs from UTC | `true` |

Pending (not fixed values):

- effect of session time zone on dates computed by Spark, and runtime/cost comparisons — needs Spark session time-zone semantics and real runs; recorded from the run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
