# b2-hx-ch06-ex02 — The retry that doubled gold (independent break-fix)
## 1. Identity
b2-hx-ch06-ex02 · Book 2 Chapter 6 · Independent break-fix · Verification: Colab model; platform lab pending real platform run.
## 2. Objective
Diagnose from the run log and gold counts that a retry reran an appending publish; fix publish to replace the week's output; prove S3 and S4.
## 3. Brief
Gold rows doubled after a retry.
## 4. Starter intent
Publish writes with append; injected failure after publish wrote, then retry.
## 5. Expected starter behavior (design intent)
Gold rows twice the expected after retry; run log shows publish run twice for the same week; S4 FAIL.
## 6. Acceptance
Starter shows doubling; fixed run passes S3, S4; diagnosis ties the doubling to append plus retry.
## 7. Expected-evidence lines
RETRY task=publish attempt=2; GOLD rows=<2x expected> (starter); fixed: GOLD rows=<expected> sha256=<hex>; VERIFY OK.

## Environment and evidence
- Official test environment: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

- Platform labs: real labs on the author's registered accounts (Databricks, AWS, Azure, GCP), pending real platform run. Workbook screenshots and platform outputs stay marked pending until then; no platform result is presented as verified.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch06/ex02/job-weekly-pack.json` | 36 | 589 | `f218257e2e03d92ccef42b8f416ec608c2143bf9dbe284488960af6a11068789` |
| `b2-ch06/job-weekly-pack.json` | 40 | 653 | `e44abee4ead0210394a1d50ee0d4070090aa88f4c565a77faee8ca87115e1ebc` |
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
| task order (dependencies respected) | `["ingest", "validate", "transform", "publish"]` |
| normal run: task states | `{"ingest": "success", "publish": "success", "transform": "success", "validate": "success"}` |
| normal run: log (task, attempt, state) | `[["ingest", 1, "success"], ["validate", 1, "success"], ["transform", 1, "success"], ["publish", 1, "success"]]` |
| transform fails first attempt then retry: log | `[["ingest", 1, "success"], ["validate", 1, "success"], ["transform", 1, "failed"], ["transform", 2, "success"], ["publish", 1, "success"]]` |
| validate fails (0 retries): states of later tasks | `{"ingest": "success", "publish": "skipped", "transform": "skipped", "validate": "failed"}` |
| validate fails: log | `[["ingest", 1, "success"], ["validate", 1, "failed"], ["transform", 0, "skipped"], ["publish", 0, "skipped"]]` |
| ex02 publish writes mode / fails first attempt | `["append", true]` |

Pending (not fixed values):

- gold counts and SHA-256 after rerun/retry — outputs are written by Spark; the Book 1 Chapter 34 agreed pack values can be cited as the reference, but byte-level SHA-256 of Spark-written Parquet is not derivable.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
