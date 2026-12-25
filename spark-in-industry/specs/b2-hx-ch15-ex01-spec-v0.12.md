# b2-hx-ch15-ex01 — Write the workflow and run its checks (guided)
## 1. Identity
b2-hx-ch15-ex01 · Book 2 Chapter 15 · Guided · Verification: Colab model: the checks run in the notebook, and the workflow file is checked statically; running the workflow on GitHub is a separate environment and is pending.
## 2. Objective
Write ci_check.py, write the workflow, run tests and validation, check the workflow statically, do Section 15.6, and write the CI note.
## 3. Brief
A change to the weekly pack broke the quarantine: lines with unknown clinics were counted instead of set aside. The tests from Book 1 Chapter 32 would have caught it, but nobody ran them, and the change reached prod.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch15/ci_check.py with load_workflow(path), check_triggers(wf), check_needs(wf), check_branch(wf) and scan_secrets(path).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: W0 Workflow parses: The YAML parses; W1 Triggers: Runs on pull requests and pushes to main; W2 Tests run: The tests run, and pass on the good code; W3 Deploy depends on tests: The deploy job needs the test job to succeed; W4 Prod from main: Prod deploy runs only on main; W5 No credentials: No credential appears in the workflow; secrets are referenced by name
## 6. Acceptance
Completed module passes W0, W1, W2, W3, W4, W5; a rerun gives the same results; Section 15.6 experiments recorded with predictions; the chapter note written; evidence returned as listed below.
## 7. Expected-evidence lines
W0 PASS; W1 PASS; W2 PASS; W3 PASS; W4 PASS; W5 PASS; VERIFY OK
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
