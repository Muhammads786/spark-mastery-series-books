# b2-hx-ch11-ex01 — Build filters and masks, and check them per role (guided)
## 1. Identity
b2-hx-ch11-ex01 · Book 2 Chapter 11 · Guided · Verification: Colab model: filtered and masked views in Spark SQL, checked per role; platform lab with Unity Catalog row filters and column masks, pending real platform run.
## 2. Objective
Write governance.py, create role views, check rows, masks and totals, check exposure, write the access log, do Section 11.6, and write the governance note.
## 3. Brief
Clinic managers asked for access to appointment data for their own clinics. The governance reviewer agreed, with two conditions: "A clinic manager sees only their own clinic's appointments, and only the data team sees patient identifiers." A grant on a table is all or nothing: it lets a role read the table, with every row and column. The conditions need finer control. And after access is given, the reviewer wants to know who read what.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch11/governance.py with create_role_view(role), reachable_objects(role), check_exposure(role) and log_access(...).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: G0 Views created: Each role has its view; G1 Row filter: A clinic manager's view has only that clinic's rows; G2 Column mask: Patient identifiers are masked for roles that may not see them; G3 Totals unchanged: Counts per clinic for authorized roles equal the unfiltered counts; G4 No exposure: No view or table reachable by a role exposes a masked column; G5 Audit: The access log records each query's role, object and row count
## 6. Acceptance
Completed module passes G0, G1, G2, G3, G4, G5; a rerun gives the same results; Section 11.6 experiments recorded with predictions; the chapter note written; evidence returned as listed below.
## 7. Expected-evidence lines
G0 PASS; G1 PASS; G2 PASS; G3 PASS; G4 PASS; G5 PASS; VERIFY OK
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
