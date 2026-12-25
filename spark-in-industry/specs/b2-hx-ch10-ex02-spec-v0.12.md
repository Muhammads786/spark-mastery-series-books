# b2-hx-ch10-ex02 — The dev job that pointed at prod (independent break-fix)
## 1. Identity
b2-hx-ch10-ex02 · Book 2 Chapter 10 · Independent break-fix · Verification: Colab model for the namespace and grant plan, checked by the Chapter 2 policy model; platform lab in Unity Catalog, pending real platform run.
## 2. Objective
A dev job's configuration pointed at the prod schema. Diagnose it from the resolved configuration, the guard output and the grant table; fix the configuration, guard and grants; and prove U0–U5.
## 3. Brief
Healix dev and prod tables had the same names, in the same place. One afternoon a dev job, testing a change to the weekly pack, wrote its output to the prod table. The prod pack for that week was replaced by a test result, and nobody noticed until a clinic manager asked why the figures had changed. Arun asks for a structure in which dev and prod cannot be confused, and in which each job can write only where it should. Ravi adds: "And write down who owns each object, and who may read it."
## 4. Starter intent
Starter includes the faulty copy: ex02 config copy — A dev job configuration that points at the prod schema. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch10-ex02, print the dev job's resolved configuration and its target table. If the target's catalog or schema is prod, that is the fault. Then check whether the guard ran: if U4 did not refuse it, the guard was missing or disabled. Finally check the grants: if the dev job could write to prod, its grants were too broad (U2). The fix corrects the configuration, enables the guard, and removes any grant that lets dev write to prod.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (U0, U1, U2, U3, U4, U5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: U0 PASS; U1 PASS; U2 PASS; U3 PASS; U4 PASS; U5 PASS; VERIFY OK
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
