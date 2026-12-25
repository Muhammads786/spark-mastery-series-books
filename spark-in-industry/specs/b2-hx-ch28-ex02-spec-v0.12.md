# b2-hx-ch28-ex02 — The hand-edited outputs (independent break-fix)
## 1. Identity
b2-hx-ch28-ex02 · Book 2 Chapter 28 · Independent break-fix · Verification: Colab: the example incident worked on a broken copy of the pipeline; platform lab for alerts and run history on the deployed pipeline, pending real platform run.
## 2. Objective
A colleague fixed an incident by editing outputs by hand, and the next run breaks again. Diagnose it, fix the cause, recover, clean up, and prove I2–I4. Then write a report whose answer to question 3 explains why the first fix did not last.
## 3. Brief
Healix puts the learner on call for the weekly pack for one week. The operations director wants every incident handled the same way, with a report that shows what happened, why, what was done, and how the recovery was proved. A colleague "fixed" an earlier incident by editing the outputs by hand. The pack looked right on Monday, and broke again the next run.
## 4. Starter intent
Starter includes the faulty copy: ex02 copy — Outputs edited by hand after a failure, with the cause left in place. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A colleague fixed an incident by editing outputs by hand, and the next run breaks again. Diagnose it, fix the cause, recover, clean up, and prove I2–I4. Then write a report whose answer to question 3 explains why the first fix did not last.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch28-ex02, compare the current outputs with expected values, and rerun the pipeline. If the rerun breaks again, the cause is still present. Look for signs of hand edits, such as outputs newer than the last run or differing from what the pipeline writes. Find the cause in logs and inputs, fix it, rerun and prove.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (I0, I1, I2, I3, I4, I5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: I0 PASS; I1 PASS; I2 PASS; I3 PASS; I4 PASS; I5 PASS; VERIFY OK

## 6a. The twelve criteria
The exercise meets all twelve, with one evidence file for each:
- 1. **Baseline:** A known-good state is established before the failure is injected.
- 2. **Failure injection:** Reproducible code creates the incident.
- 3. **Failure evidence:** The injected fault is shown to cause an error or a wrong state.
- 4. **Diagnosis:** The evidence is enough to find the root cause without help.
- 5. **Recovery:** A technically correct recovery procedure is carried out.
- 6. **Data reconciliation:** Recovered results are compared with independently established expected results.
- 7. **Idempotency:** The recovery or the corrected step is repeated and changes nothing, where that applies.
- 8. **Prevention:** A preventive control is implemented and tested.
- 9. **Negative testing:** The control is shown to detect or block the original failure.
- 10. **Isolation:** Nothing outside the exercise is changed.
- 11. **Reproducibility:** The exercise runs in a fresh environment without manual repair of the code.
- 12. **Post-incident report:** The findings and the recovery evidence are written down.

## 8. Learner files and answers are separate
- The notebook, the starter, its comments, its cell titles, its function names and its error messages must not reveal the root cause or the recovery. They show the ticket, the evidence and the tasks.
- The solution, the expected causes and the model reports live only in the worked answers companion (answers.md) and in a separate solution file that no learner notebook links to or imports.
- Check functions say that a recovery is incomplete. They do not say what is missing beyond the name of the failed check.
- The platform lab contains the solution. The notebook tells the learner to finish the diagnosis before opening infra/.

## 9. Simulated or platform
- Everything that stands for an enterprise feature is labeled "simulated" in the notebook output: catalog permissions, service identities, deployment approvals, job schedulers, other jobs, distribution lists.
- Only evidence from infra/ after a real run is labeled "platform". No cell prints a platform claim.

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook in a fresh runtime and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (alerts and run history on the deployed pipeline): infra/b2-ch28, pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch28 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12, matched with the v0.12 chapter and fixtures. No code written or run.

## Fixtures and expected values (v0.12)

Fixture files, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch28/acceptance-criteria.json` | 64 | 1859 | `064090460f2a0714f55175ac81653c53216e1a2ec873d7ba338ebaa82790487b` |
| `b2-ch28/ex02/outputs-edited.json` | 4 | 60 | `fe5e33e6c6018158b88f3cb1ce656fad8637e116747b2b1f19bb8c9e1d62cd83` |
| `b2-ch28/incident-lifecycle.json` | 39 | 831 | `194030a0f57655e49df4f98c7c514f344d3e0118fc485b173f11661ddaf3374e` |
| `b2-ch28/incident.json` | 11 | 237 | `a0122679da6a129a45538d8cfb5e91e1280638907f9e113c05e7ea7f6a384014` |
| `b2-ch28/post-incident-report-template.json` | 48 | 971 | `6c1aa7439d756f67f9eddfd341d4240bfee24d444e20ec744756abc1b29063ef` |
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
| lifecycle stages | `7` |
| acceptance criteria | `12` |
| post-incident report questions | `7` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
