# b2-hx-ch28-ex01 — Work the example incident and write the record (guided)
## 1. Identity
b2-hx-ch28-ex01 · Book 2 Chapter 28 · Guided · Verification: Colab: the example incident worked on a broken copy of the pipeline; platform lab for alerts and run history on the deployed pipeline, pending real platform run.
## 2. Objective
Write incident.py, work the example incident through the method, restore outputs, clean up, do Section 28.6, and write the incident record.
## 3. Brief
Healix puts the learner on call for the weekly pack for one week. The operations director wants every incident handled the same way, with a record that shows what happened, why, what was done, and how recovery was proved. A colleague "fixed" an earlier incident by editing the outputs by hand. The pack looked right on Monday, and broke again the next run.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch28/incident.py with collect_evidence(run_dir), compare_outputs(outputs, expected), cleanup_listing(paths) and write_record(fields).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: I0 Evidence collected: Logs, outputs, configuration and inputs saved before changes; I1 Symptom recorded: The symptom is described as observed; I2 Cause found: The cause is named, with the evidence that shows it; I3 Recovered: Outputs restored and matching expected SHA-256; I4 Cleaned up: Staging and temporary data removed; cleanup listing recorded; I5 Record complete: The incident record has every section
## 6. Acceptance
Completed module passes I0, I1, I2, I3, I4, I5; a rerun gives the same results; Section 28.6 experiments recorded with predictions; the chapter deliverable written; evidence returned as listed below.
## 7. Expected-evidence lines
I0 PASS; I1 PASS; I2 PASS; I3 PASS; I4 PASS; I5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (proposed folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (alerts and run history on the deployed pipeline): a real lab on the author's registered accounts (the deployed pipeline on Databricks, and the clouds where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch28 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.11, reviewed against the v0.9 chapters and fixtures. Staging waits for the decisions listed in STAGING-READINESS-v0.11.md. No code written or run.

## Fixtures and expected values (v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.9.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch28/ex02/outputs-edited.json` | 4 | 60 | `fe5e33e6c6018158b88f3cb1ce656fad8637e116747b2b1f19bb8c9e1d62cd83` |
| `b2-ch28/incident.json` | 11 | 237 | `a0122679da6a129a45538d8cfb5e91e1280638907f9e113c05e7ea7f6a384014` |
| `b2-ch28/record-template.json` | 13 | 163 | `23163dfa2704b9efb32628fb8439d07b9ddcf391594d463178c8167185d9fe27` |
| `b2-ch28/run-log.csv` | 4 | 149 | `72356eb80bc076d4ef31db332bb1745dd185d3697760492c963d67cc7359371d` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| run log events | `4` |
| run log shows input rows read = 0 | `true` |
| run log final status | `"success"` |
| incident: run status / cause | `["success", "input path pointed at an empty folder"]` |
| incident evidence items | `["run log", "input listing", "output listing"]` |
| record template sections / count | `[["symptom", "detection", "containment", "cause", "evidence", "fix", "recovery", "cleanup", "prevention"], 9]` |
| ex02 outputs edited by hand and cause left in place | `[true, true]` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
