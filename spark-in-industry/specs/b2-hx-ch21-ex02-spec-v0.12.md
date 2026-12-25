# b2-hx-ch21-ex02 — The report that compared against the wrong reference (independent break-fix)
## 1. Identity
b2-hx-ch21-ex02 · Book 2 Chapter 21 · Independent break-fix · Verification: Colab model: the comparison and report generated from outputs and a filled template, checked against expected reports; platform lab on AWS EMR, pending real platform run.
## 2. Objective
A report claims identical outputs but compares against the wrong reference pack. Diagnose it from the reference identity, redo the comparison, and prove R0–R2.
## 3. Brief
The partner's engineers ask whether to use AWS Glue or Amazon EMR for the weekly pack, and want the answer in writing. They also want a migration report that shows the pack on AWS equals the Databricks-track pack. A draft report says "outputs identical". Arun checks, and finds that the comparison used last month's reference pack.
## 4. Starter intent
Starter includes the faulty copy: ex02 report copy — A report that compares against the wrong reference pack. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A report claims identical outputs but compares against the wrong reference pack. Diagnose it from the reference identity, redo the comparison, and prove R0–R2.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch21-ex02, read the reference named in the report: its track, week and SHA-256 values. Compare with the reference that should have been used. If the week or track differs, the comparison used the wrong reference. Then redo the comparison with the correct reference. The fix uses the correct reference, and R1 checks the reference identity in future.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (R0, R1, R2, R3, R4, R5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: R0 PASS; R1 PASS; R2 PASS; R3 PASS; R4 PASS; R5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (EMR on AWS): a real lab on the author's registered accounts (AWS), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch21 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch21/ex02/report-reference.json` | 4 | 81 | `4b9ff61adb42afa41f29a1c317ade2737012dfa5836c3538e04669c6b81b6d2f` |
| `b2-ch21/reference-identity.json` | 5 | 134 | `d088fa2dbd691b6abddd3d9483afb6992ffcd2c11c53f3ec6e4f811b4b6279e8` |
| `b2-ch21/report-template.json` | 11 | 136 | `661a5c20c9caede9a500353b6907f6fd6d6121f65e9ad20af9ff50f7f0c6c903` |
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
| reference identity: week_start | `"2026-03-30"` |
| ex02 report reference week differs from reference week | `true` |
| report template sections | `["transformations", "storage", "runtime", "tables", "operations", "security", "cost"]` |
| report template section count | `7` |
| Book 1 practice-week reference totals (attended, booked, cancelled, did_not_attend, rescheduled), from silver status counts | `[110, 5, 14, 26, 15]` |

Pending (not fixed values):

- comparison of EMR outputs with the reference pack — outputs are produced by the EMR run; recorded from the run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
