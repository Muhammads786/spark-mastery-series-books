# b2-hx-ch09-ex02 — The vacuum that broke time travel (independent break-fix)
## 1. Identity
b2-hx-ch09-ex02 · Book 2 Chapter 9 · Independent break-fix · Verification: Colab with open-source Delta Lake; platform lab on Databricks, pending real platform run.
## 2. Objective
A maintenance job vacuumed with a short retention, and a time-travel read failed. Diagnose it from the error message and the history, set a suitable retention, recover what can be recovered, and prove D2–D5.
## 3. Brief
Every night for a year, the Healix ingestion job appended the day's extracts to a Delta table of appointments. Each night added a few small files. Analysts' monthly reads now open thousands of small files. Ravi proposes a monthly maintenance job: compact the files with OPTIMIZE, and remove old files that are no longer needed with VACUUM. Lena, an analyst, objects: "Last quarter I compared this month's figures with the table as it was three months ago, using time travel. Will maintenance break that?" Both are right to care. Compaction should reduce files without changing rows. Vacuuming should remove only files that no retained version needs. The chapter shows how to do both, and how to …
## 4. Starter intent
Starter includes the faulty copy: ex02 maintenance copy — A maintenance job that vacuums with a short retention. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch09-ex02, start with the error message of the failed time-travel read. Then read the history: look for a VACUUM operation, and the retention it used. Then compare the version Lena asked for with the versions still readable. If the history shows VACUUM with a retention shorter than the age of the requested version, the cause is the short retention. The fix sets a retention that keeps the versions the business needs, and, where possible, restores what can be restored. A vacuumed file cannot be recovered from the table itself; the chapter's recovery uses the zone copies kept from Chapter 1, and says so.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (D0, D1, D2, D3, D4, D5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: D0 PASS; D1 PASS; D2 PASS; D3 PASS; D4 PASS; D5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Delta maintenance on Databricks): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch09 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch09/ex02/maintenance-settings.json` | 5 | 95 | `907dd7f1fc32c49e54d5dca0db829f088c37b961c77da0f54b21661ee0e1616a` |
| `b2-ch09/maintenance-settings.json` | 4 | 46 | `0910066a323d8ede52bea40d680daab1309ac1e004d8fde06033716407f9aa60` |
| `b2-ch09/nightly-loads.csv` | 168 | 4571 | `87041113a83a8707f98171d680ac68fa5ceeb3cd2ec74a063c293259803c069e` |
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
| nightly loads: rows / distinct nights | `[168, 14]` |
| rows per night | `[["2026-03-23", 12], ["2026-03-24", 12], ["2026-03-25", 12], ["2026-03-26", 12], ["2026-03-27", 12], ["2026-03-28", 12], ["2026-03-29", 12], ["2026-03-30", 12], ["2026-03-31", 12], ["2026-04-01", 12], ["2026-04-02", 12], ["2026-04-03", 12], ["2026-04-04", 12], ["2026-04-05", 12]]` |
| distinct appointment ids | `168` |
| cumulative rows after each night (append model) | `[12, 24, 36, 48, 60, 72, 84, 96, 108, 120, 132, 144, 156, 168]` |
| rows by clinic | `[["HX-BLK", 42], ["HX-BNE", 42], ["HX-CBD", 42], ["HX-PAR", 42]]` |
| canonical content SHA-256 of the loaded rows (not a Spark checksum) | `"0de63f2dafe9822955188861c98f2f7eebe24cf2c97df23aae14649a42882c7c"` |
| maintenance settings: retention days (normal / ex02) | `[7, 0]` |

Pending (not fixed values):

- file counts before/after compaction, history versions, VACUUM effects, time travel — depend on Delta write layout, OPTIMIZE and VACUUM behavior; recorded from the run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
