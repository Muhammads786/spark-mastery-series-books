# b2-hx-ch16-ex02 — The hand-made grant (independent break-fix)
## 1. Identity
b2-hx-ch16-ex02 · Book 2 Chapter 16 · Independent break-fix · Verification: Colab model: Terraform files parsed and checked against the intended grants table; platform lab with Terraform, pending real platform run. Whether the Terraform binary can be installed in Colab, and Free Edition support for the provider: to verify.
## 2. Objective
A hand-made grant differs from the code. Find it by comparing intended and actual, correct it, and prove T4 and T5.
## 3. Brief
A grant in prod was changed by hand, and nobody recorded why. A clinic manager could read another clinic's data. Arun asks for the grants to be described in files, so that any difference between the files and reality can be found.
## 4. Starter intent
Starter includes the faulty copy: a modeled actual state export containing a hand-made grant that the code does not declare. The fault is present before the learner starts. Task: A hand-made grant differs from the code. Find it by comparing intended and actual, correct it, and prove T4 and T5.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch16-ex02, compare the intended grants with the actual grants. Any grant in actual but not intended was added outside the code; any intended grant missing from actual was removed. The hand-made grant appears in actual only. The fix removes it, and records the change in code if it was intended.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (T0, T1, T2, T3, T4, T5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: T0 PASS; T1 PASS; T2 PASS; T3 PASS; T4 PASS; T5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Terraform for Databricks): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch16 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch16/actual-state-export.csv` | 5 | 285 | `f113bfd452222e4175645d850557d856864a1407870524285aa60371485bdfe1` |
| `b2-ch16/grants.tf` | 20 | 563 | `3a3719ee9d92375b67aa0f4a3e593786a142f91dad2b14104f6d851f54ef161f` |
| `b2-ch16/intended-grants.csv` | 4 | 230 | `574eaf22a2a6b7227db079d1b1914e6ad753a0542371a4d9c01a1b5db5bdb299` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| grants declared in grants.tf | `[["analysts", "healix_prod.gold.weekly_pack", "SELECT"], ["svc-healix-dev", "healix_dev.silver.appointments", "MODIFY"], ["svc-healix-dev", "healix_dev.silver.appointments", "SELECT"], ["svc-healix-prod", "healix_prod.gold.weekly_pack", "MODIFY"]]` |
| intended grants equal grants.tf | `true` |
| intended grants count / actual state count | `[4, 5]` |
| drift: in actual but not intended (added outside Terraform) | `[["clinic-managers", "healix_prod.silver.appointments", "SELECT"]]` |
| drift: in intended but not actual (missing) | `[]` |

Pending (not fixed values):

- terraform plan/apply output, state contents — recorded by the real platform run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
