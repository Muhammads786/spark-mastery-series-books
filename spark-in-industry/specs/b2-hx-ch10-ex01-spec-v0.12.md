# b2-hx-ch10-ex01 — Plan the namespace and grants, and show allowed and denied actions (guided)
## 1. Identity
b2-hx-ch10-ex01 · Book 2 Chapter 10 · Guided · Verification: Colab model for the namespace and grant plan, checked by the Chapter 2 policy model; platform lab in Unity Catalog, pending real platform run.
## 2. Objective
Write namespace.py, plan dev and prod, plan grants, run the decision log, run the guard, do Section 10.6, and write the namespace note.
## 3. Brief
Healix dev and prod tables had the same names, in the same place. One afternoon a dev job, testing a change to the weekly pack, wrote its output to the prod table. The prod pack for that week was replaced by a test result, and nobody noticed until a clinic manager asked why the figures had changed. Arun asks for a structure in which dev and prod cannot be confused, and in which each job can write only where it should. Ravi adds: "And write down who owns each object, and who may read it."
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch10/namespace.py with validate_name(name), list_namespace(plan), environment_of(name), check_separation(plan) and guard(job_env, target).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: U0 Names valid: Every object has a valid three-level name; U1 Separated: Dev and prod objects are in different catalogs or schemas; U2 Grants least privilege: Each job's grants are exactly the needed set; U3 Denied read: A read the principal must not make is DENY, with its rule; U4 Environment guard: A dev job whose target is prod is refused before writing; U5 Ownership recorded: Every object has an owner
## 6. Acceptance
Completed module passes U0, U1, U2, U3, U4, U5; a rerun gives the same results; Section 10.6 experiments recorded with predictions; the chapter note written; evidence returned as listed below.
## 7. Expected-evidence lines
U0 PASS; U1 PASS; U2 PASS; U3 PASS; U4 PASS; U5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Unity Catalog): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch10 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch10/ex02/dev-job-config.json` | 5 | 91 | `cbd98aa7089c91e7faf294dbf0da226df6faafd34ada1a1bf9432ae7757aadb4` |
| `b2-ch10/grants-plan.json` | 59 | 1377 | `8c66ec51dce16a4654e5c97ed5fd029072c8b167c85ec40c4dcd4ae481db5bd5` |
| `b2-ch10/namespace-plan.json` | 60 | 1065 | `0eb70e19b88baa9b3674de28b6d3da8042a7bab3a717818bd400d27cfc2c329a` |
| `b2-ch10/requests.json` | 34 | 776 | `57d8373ac539f8617099ae3fd6b8990fd15955e70d9450b3eac8220623c94cd9` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| namespace objects | `14` |
| objects by kind | `[["catalog", 2], ["schema", 6], ["table", 4], ["volume", 2]]` |
| objects by catalog | `[["healix_dev", 7], ["healix_prod", 7]]` |
| grants in plan | `11` |
| request svc-healix-dev SELECT on healix_dev.silver.appointments | `"ALLOW"` |
| request svc-healix-prod MODIFY on healix_prod.gold.weekly_pack | `"ALLOW"` |
| request analysts SELECT on healix_prod.gold.weekly_pack | `"ALLOW"` |
| request svc-healix-dev SELECT on healix_prod.silver.appointments | `"DENY"` |
| request analysts SELECT on healix_prod.silver.appointments | `"DENY"` |
| request svc-healix-dev MODIFY on healix_prod.gold.weekly_pack | `"DENY"` |
| ex02 dev job target environment vs job environment | `["prod", "dev"]` |
| ex02 guard refuses (target env differs from job env) | `true` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
