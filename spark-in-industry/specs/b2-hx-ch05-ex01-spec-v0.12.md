# b2-hx-ch05-ex01 — Register and query tables by name, and show their history (guided)
## 1. Identity
b2-hx-ch05-ex01 · Book 2 Chapter 5 · Guided build · Verification: Colab (local Delta catalog).
## 2. Objective
Register silver as a managed Delta table and gold as an external Delta table; query by name; describe; read history; record drop behavior.
## 3. Brief
Analysts query by path; a moved folder broke reports.
## 4. Starter intent
catalog_tables.py skeleton raising NotImplementedError; Delta configured as Book 1 Chapter 21; inputs from Chapter 1 outputs.
## 5. Acceptance checks
C0 catalog ready; C1 tables listed; C2 query by name equals Book 1; C3 kind and location recorded; C4 history sequence as specified; C5 drop behavior recorded as observed.
## 6. Negative cases
5a external files moved; 5b drop external; 5c drop managed; 5d double append.
## 7. Expected-evidence lines
TABLE <name> kind=MANAGED|EXTERNAL location=<path>; QUERY <name> rows=<n>; HISTORY <name> versions=<list>; DROP <name> files_remain=yes|no (recorded); VERIFY OK.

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
| `b2-ch05/README.md` | 1 | 351 | `2e7d215853ba87a5f6d48bc5fbaec1dcfd8e8fbba5ca3f4c3c6b678e6adb2240` |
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
| silver.appointments contents: rows | `170` |
| silver.appointments rows by clinic | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` |
| silver.appointments rows by status | `[["attended", 110], ["booked", 5], ["cancelled", 14], ["did_not_attend", 26], ["rescheduled", 15]]` |

Pending (not fixed values):

- history rows (versions, operations) — history is written by Delta commits; plain Python and SQLite cannot reproduce Delta transaction-log semantics.
- what dropping a managed vs external table leaves behind — depends on Delta/Spark DROP TABLE behavior and file layout, recorded from the real run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
