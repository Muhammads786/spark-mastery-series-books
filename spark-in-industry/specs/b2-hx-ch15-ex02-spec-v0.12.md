# b2-hx-ch15-ex02 — The workflow that deployed despite failing tests (independent break-fix)
## 1. Identity
b2-hx-ch15-ex02 · Book 2 Chapter 15 · Independent break-fix · Verification: Colab model: the checks run in the notebook, and the workflow file is checked statically; running the workflow on GitHub is a separate environment and is pending.
## 2. Objective
The workflow deploys even when tests fail. Diagnose it from the workflow and check output, fix it, and prove W3.
## 3. Brief
A change to the weekly pack broke the quarantine: lines with unknown clinics were counted instead of set aside. The tests from Book 1 Chapter 32 would have caught it, but nobody ran them, and the change reached prod.
## 4. Starter intent
Starter includes the faulty copy: ex02 workflow — A workflow that deploys even when tests fail. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch15-ex02, read the workflow's jobs. Find the deploy job and its dependencies. If it does not need the test job, it can run when tests fail. Then check the run order in the static check output. The fix adds the dependency.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (W0, W1, W2, W3, W4, W5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: W0 PASS; W1 PASS; W2 PASS; W3 PASS; W4 PASS; W5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (GitHub Actions and deployment to Databricks): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch15 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch15/ex02/workflow.yml` | 11 | 148 | `f68dfb4eef52f3cae86eea4a06f1ea7bd883bf5afb9383950ceb97386352c44f` |
| `b2-ch15/scenarios.json` | 28 | 502 | `48b5c0eecc13618064e721afd42285c276ed3c5c2edd9dab1cb5679b996ff62e` |
| `b2-ch15/workflow.yml` | 18 | 338 | `915511605bc540df29912f361854387ca4d3a6465697369db9b6db0f4ecc80a3` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| normal workflow: triggers | `["pull_request", "push"]` |
| normal workflow: jobs and their needs/if/environment | `{"deploy-dev": {"environment": null, "if": "github.ref == 'refs/heads/main'", "needs": ["test"]}, "deploy-prod": {"environment": "prod", "if": "github.ref == 'refs/heads/main'", "needs": ["test"]}, "test": {"environment": null, "if": null, "needs": []}}` |
| ex02 workflow: triggers | `["push"]` |
| ex02 workflow: jobs and their needs/if/environment | `{"deploy-prod": {"environment": "prod", "if": "always()", "needs": []}, "test": {"environment": null, "if": null, "needs": []}}` |
| scenario pr-tests-pass: outcome | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "success", "triggered": true}` |
| scenario pr-tests-fail: outcome | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "failure", "triggered": true}` |
| scenario main-tests-pass: outcome | `{"deploy-dev": "runs", "deploy-prod": "runs", "test": "success", "triggered": true}` |
| scenario main-tests-fail: outcome | `{"deploy-dev": "skipped", "deploy-prod": "skipped", "test": "failure", "triggered": true}` |
| ex02 scenario main-tests-pass: outcome | `{"deploy-prod": "runs", "test": "success", "triggered": true}` |
| ex02 scenario main-tests-fail: outcome | `{"deploy-prod": "runs", "test": "failure", "triggered": true}` |
| ex02 deploy-prod has if: always() and no needs | `["always()", []]` |

Pending (not fixed values):

- actual GitHub Actions run results, approval prompts, logs — recorded by the real platform run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
