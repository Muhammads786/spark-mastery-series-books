# b2-hx-ch30-ex02 — Diagnose and recover F7 and F8, then defend (independent break-fix and defense)
## 1. Identity
b2-hx-ch30-ex02 · Book 2 Chapter 30 · Independent break-fix and defense · Verification: Colab for F5, F6 and F8; Colab model for F7; platform lab for streaming and scheduling incidents on the deployed pipeline, pending real platform run.
## 2. Objective
Diagnose F7 and F8 independently, recover, prove and clean up, then write the defense of all eight incidents.
## 3. Brief
Later in the week, attendance counts are lower than expected because events arrived late. Then the events stream fails after its checkpoint is lost. Two runs of the weekly job overlap and outputs are doubled. And a rerun fails because staging data from a failed run is still there. After the week, the operations director asks for a written defense of how all eight incidents were handled.
## 4. Starter intent
Starter includes the F7 copy (a schedule model with overlapping runs) and the F8 copy (staging data left after a failed run). The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: Diagnose F7 and F8 independently, recover, prove and clean up, then write the defense of all eight incidents.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch30-ex02, work F7 and F8 independently. For F7, read the run log for overlapping start and end times, and check outputs for doubling. For F8, list staging paths after the failed run and before the rerun. Recover, prove, clean up, then write the defense of all eight incidents.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (F5 diagnosed, F5 recovered, F6 diagnosed, F6 recovered, F7 diagnosed, F7 recovered, F8 diagnosed, F8 recovered, Defense); no check is weakened to make it pass. The written defense covers all eight incidents and is checked against the rubric.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: F5 diagnosed PASS; F5 recovered PASS; F6 diagnosed PASS; F6 recovered PASS; F7 diagnosed PASS; F7 recovered PASS; F8 diagnosed PASS; F8 recovered PASS; Defense PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (proposed folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (streaming and scheduling incidents on the deployed pipeline): a real lab on the author's registered accounts (the deployed pipeline on Databricks, and the clouds where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch30 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.11, reviewed against the v0.9 chapters and fixtures. Staging waits for the decisions listed in STAGING-READINESS-v0.11.md. No code written or run.

## Fixtures and expected values (v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.9.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch30/F5-late-events.json` | 17 | 314 | `14cc0500bbda9d85fdda71180d575cbcbdbbf60481d19b4ce04919beb05c8465` |
| `b2-ch30/F6-checkpoint.json` | 4 | 63 | `dafc868f14ce1ffaa500e1b6781e03c10f880e52010a26042f131ecb103c6d9a` |
| `b2-ch30/F7-run-log.csv` | 3 | 157 | `fb9bf9a4a068bb284d2bd83fd5375a0d64e312dd30afde4a5c829e8985de14ad` |
| `b2-ch30/F8-staging-listing.txt` | 2 | 46 | `e88461fab5d66cf1152ff3f2ea3053d4b5ab4b43592cf57637a85d90792f546c` |
| `b2-ch30/expected-diagnoses.json` | 6 | 127 | `134389675a7b6321d0ebb2c074a61f0ebaa279ef903f8d63ee636835f98c4dd0` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| F5 events arriving after the pack was built | `["E102", "E103"]` |
| F5 events arriving before the pack was built | `["E101"]` |
| F6 checkpoint state | `"missing"` |
| F7 overlapping run pairs | `[["A", "B"]]` |
| F8 leftover staging entries | `["staging/run-003/part-1", "staging/run-003/part-2"]` |
| expected diagnoses (fixture's own labels) | `{"F5": "late events", "F6": "checkpoint lost or corrupted", "F7": "overlapping runs", "F8": "leftover staging data"}` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
