# b2-hx-ch14-ex02 — The prod target that inherited dev (independent break-fix)
## 1. Identity
b2-hx-ch14-ex02 · Book 2 Chapter 14 · Independent break-fix · Verification: Colab model: bundle files parsed, validated and rendered per target; platform lab deploying a bundle with the command-line tool, pending real platform run.
## 2. Objective
The prod target inherited a dev variable and writes to the dev catalog. Diagnose it from the rendered targets, fix it, and prove B3–B5.
## 3. Brief
Deployments at Healix were done by clicking in the workspace: open the job, change a setting, save. After a problem, Arun asked which version of the code was in prod, and nobody could say. Ravi proposes describing the project in files kept in Git, with separate targets for dev and prod, and deploying from those files.
## 4. Starter intent
Starter includes the faulty copy: ex02 bundle — A prod target that inherits a dev variable. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch14-ex02, render both targets and read the prod render. If prod's catalog is the dev catalog, find where that value came from: the prod override, or the default. If prod has no override, it inherited the default. The fix adds the prod override.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (B0, B1, B2, B3, B4, B5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: B0 PASS; B1 PASS; B2 PASS; B3 PASS; B4 PASS; B5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (bundles on Databricks): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch14 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch14/databricks.yml` | 27 | 584 | `3ab5e956080b57d12504ef72b5d7ff75ad6dc6bf13327304c631f0dfc943b304` |
| `b2-ch14/ex02/databricks.yml` | 26 | 557 | `32a1cdf7001faaebe3a4e752194231aa94f14abc6f3f216b1362847c1d7944fa` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| normal: variable defaults | `{"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files"}` |
| normal: target dev rendered job values | `{"mode": "development", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files", "name": "healix-weekly"}}` |
| normal: target prod rendered job values | `{"mode": "production", "rendered": {"catalog": "healix_prod", "lake_root": "/Volumes/healix_prod/landing/files", "name": "healix-weekly"}}` |
| normal: prod catalog differs from dev catalog | `true` |
| ex02: variable defaults | `{"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files"}` |
| ex02: target dev rendered job values | `{"mode": "development", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_dev/landing/files", "name": "healix-weekly"}}` |
| ex02: target prod rendered job values | `{"mode": "production", "rendered": {"catalog": "healix_dev", "lake_root": "/Volumes/healix_prod/landing/files", "name": "healix-weekly"}}` |
| ex02: prod catalog equals dev catalog | `true` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.

Bundle file (v0.7): the catalog and the lake root are passed to the job as job parameters, because a bundle job does not accept `catalog` or `lake_root` as job fields. Rendered job values are the job name and the defaults of the two parameters.
