# b2-hx-ch11-ex02 — The second view that exposed patient identifiers (independent break-fix)
## 1. Identity
b2-hx-ch11-ex02 · Book 2 Chapter 11 · Independent break-fix · Verification: Colab model: filtered and masked views in Spark SQL, checked per role; platform lab with Unity Catalog row filters and column masks, pending real platform run.
## 2. Objective
A mask hides a column in one view, but a second view exposes it. Diagnose it by listing reachable objects per role, fix the exposure, and prove G1–G5.
## 3. Brief
Clinic managers asked for access to appointment data for their own clinics. The governance reviewer agreed, with two conditions: "A clinic manager sees only their own clinic's appointments, and only the data team sees patient identifiers." A grant on a table is all or nothing: it lets a role read the table, with every row and column. The conditions need finer control. And after access is given, the reviewer wants to know who read what.
## 4. Starter intent
Starter includes the faulty copy: ex02 views — Two views, one masked and one not. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch11-ex02, list every object each role can read, not only the role's main view. Query each one and look at the patient identifier column. If one object shows the real values to a role that may not see them, that object is the exposure. Then check how that object was created: a view over the base table without the mask, or a grant on the base table itself. The fix masks the column in every path, or removes the role's access to the unmasked object.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (G0, G1, G2, G3, G4, G5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: G0 PASS; G1 PASS; G2 PASS; G3 PASS; G4 PASS; G5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (row filters, column masks and audit in Unity Catalog): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch11 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch11/roles.json` | 42 | 692 | `ebebd603cd9036128c5b2f3d96753d4f348b93adf3cb06c961b577b114571d3b` |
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
| data-team: rows visible | `170` |
| data-team: patient_id shown | `true` |
| data-team: visible rows by clinic | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` |
| manager-HX-BLK: rows visible | `42` |
| manager-HX-BLK: patient_id shown | `false` |
| manager-HX-BLK: visible rows by clinic | `[["HX-BLK", 42]]` |
| manager-HX-BNE: rows visible | `43` |
| manager-HX-BNE: patient_id shown | `false` |
| manager-HX-BNE: visible rows by clinic | `[["HX-BNE", 43]]` |
| manager-HX-CBD: rows visible | `43` |
| manager-HX-CBD: patient_id shown | `false` |
| manager-HX-CBD: visible rows by clinic | `[["HX-CBD", 43]]` |
| manager-HX-PAR: rows visible | `42` |
| manager-HX-PAR: patient_id shown | `false` |
| manager-HX-PAR: visible rows by clinic | `[["HX-PAR", 42]]` |
| analysts: rows visible | `170` |
| analysts: patient_id shown | `false` |
| analysts: visible rows by clinic | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` |
| clinic totals over all silver rows (unchanged by masking) | `[["HX-BLK", 42], ["HX-BNE", 43], ["HX-CBD", 43], ["HX-PAR", 42]]` |
| silver rows used (practice week) | `170` |

Pending (not fixed values):

- enforcement of row filters, masks and views on the platform — the model derives what each role should see; whether the platform enforces it is shown only by the real platform run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
