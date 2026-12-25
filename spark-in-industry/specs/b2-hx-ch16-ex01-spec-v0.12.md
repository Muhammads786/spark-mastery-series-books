# b2-hx-ch16-ex01 — Write the resource files and check them against the intended state (guided)
## 1. Identity
b2-hx-ch16-ex01 · Book 2 Chapter 16 · Guided · Verification: Colab model: Terraform files parsed and checked against the intended grants table; platform lab with Terraform, pending real platform run. Whether the Terraform binary can be installed in Colab, and Free Edition support for the provider: to verify.
## 2. Objective
Write tf_check.py, parse and list resources, compare with intended, do Section 16.6, and write the infrastructure note.
## 3. Brief
A grant in prod was changed by hand, and nobody recorded why. A clinic manager could read another clinic's data. Arun asks for the grants to be described in files, so that any difference between the files and reality can be found.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch16/tf_check.py with parse_resources(paths), list_resources(parsed), compare(a, b).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: T0 Parses: The files parse; T1 Resources listed: Every intended resource is declared; T2 References: References between resources resolve; T3 Intended equals code: The declared grants equal the intended grants table; T4 Drift found: Differences between actual and intended are reported; T5 No drift after fix: After correction, actual equals intended
## 6. Acceptance
Completed module passes T0, T1, T2, T3, T4, T5; a rerun gives the same results; Section 16.6 experiments recorded with predictions; the chapter note written; evidence returned as listed below.
## 7. Expected-evidence lines
T0 PASS; T1 PASS; T2 PASS; T3 PASS; T4 PASS; T5 PASS; VERIFY OK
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
