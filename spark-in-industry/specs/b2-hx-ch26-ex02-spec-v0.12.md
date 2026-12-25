# b2-hx-ch26-ex02 — The runtime setting that changed a date (independent break-fix)
## 1. Identity
b2-hx-ch26-ex02 · Book 2 Chapter 26 · Independent break-fix · Verification: Colab: a job wrapper with Google Cloud configuration calling the unchanged Book 1 transformations; platform lab on Google Cloud Managed Service for Apache Spark, pending real platform run.
## 2. Objective
A runtime setting differs between serverless and cluster configurations and changes a date. Diagnose it from the config diff and the differing dates, fix the settings, and prove P2 and P3.
## 3. Brief
The Google Cloud partner asks whether to run the weekly pack serverless or on clusters. In a trial, the two runs produced different dates for some appointments. A runtime setting differed between the serverless and cluster configurations.
## 4. Starter intent
Starter includes the faulty copy: ex02 configurations — Serverless and cluster configurations with a differing runtime setting. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A runtime setting differs between serverless and cluster configurations and changes a date. Diagnose it from the config diff and the differing dates, fix the settings, and prove P2 and P3.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch26-ex02, diff the serverless and cluster configurations. Find settings that affect results, such as the time zone. If one differs, compare the dates that differ in the outputs with appointment times near midnight. The fix sets the same result-affecting settings in both, explicitly, and P3 checks the diff.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (P0, P1, P2, P3, P4, P5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: P0 PASS; P1 PASS; P2 PASS; P3 PASS; P4 PASS; P5 PASS; VERIFY OK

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
