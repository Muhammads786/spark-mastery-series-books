# b2-hx-ch28-ex02 — The hand-edited outputs (independent break-fix)
## 1. Identity
b2-hx-ch28-ex02 · Book 2 Chapter 28 · Independent break-fix · Verification: Colab: the example incident worked on a broken copy of the pipeline; platform lab for alerts and run history on the deployed pipeline, pending real platform run.
## 2. Objective
A colleague fixed an incident by editing outputs by hand, and the next run breaks again. Diagnose it, fix the cause, recover, clean up, and prove I2–I4.
## 3. Brief
Healix puts the learner on call for the weekly pack for one week. The operations director wants every incident handled the same way, with a record that shows what happened, why, what was done, and how recovery was proved. A colleague "fixed" an earlier incident by editing the outputs by hand. The pack looked right on Monday, and broke again the next run.
## 4. Starter intent
Starter includes the faulty copy: ex02 copy — Outputs edited by hand after a failure, with the cause left in place. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A colleague fixed an incident by editing outputs by hand, and the next run breaks again. Diagnose it, fix the cause, recover, clean up, and prove I2–I4.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch28-ex02, compare the current outputs with expected values, and rerun the pipeline. If the rerun breaks again, the cause is still present. Look for signs of hand edits, such as outputs newer than the last run or differing from what the pipeline writes. Find the cause in logs and inputs, fix it, rerun and prove.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (I0, I1, I2, I3, I4, I5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: I0 PASS; I1 PASS; I2 PASS; I3 PASS; I4 PASS; I5 PASS; VERIFY OK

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
