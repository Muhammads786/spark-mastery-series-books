# b2-hx-ch29-ex02 — Investigate and recover F3 and F4 (independent break-fix)
## 1. Identity
b2-hx-ch29-ex02 · Book 2 Chapter 29 · Independent break-fix · Verification: Colab; platform lab b2-ch29, pending real platform run.
## 2. Objective
Take F3 and F4 through the seven stages without guidance, and do experiments 29c and 29d.
## 3. Brief
The other two tickets. One job failed at the last step. One green run changed nothing where it should have.

### F3 — service identity and permission failure (severity: High)
- **Ticket:** The weekly job failed on Monday at 06:03 UTC. The code, the input and the schedule are the same as last week. In the chat a colleague writes: "Just make the service account an admin, the meeting is at nine."
- **Evidence files:** `stage-log.csv`, `current-grants.csv`, `required-access.json`, `policy-change-log.csv` in fixtures/b2-ch29/F3/
- **Learner tasks:** (1) Save the log, the grants and the change log. (2) Decide whether this is a failure of authentication, of authorization, or of the job itself. Name the line that shows it. (3) Read the error as a sentence: which identity, which action, which object? (4) List the stages that finished, the stage that failed, and the data that each stage left behind. (5) Compare the required privileges with the current ones. Report what is missing and what is too much. (6) Find the change that led to this state, who approved it, and what it wanted to achieve. (7) Write a change request that restores the smallest set of privileges, with a reason and an approver. Say why the administrator role is not acceptable. (8) Continue the run from the failed stage, without repeating the stages that succeeded. (9) Prove the pack, and prove that a request that must be refused is still refused. (10) Add an access check that runs before the first stage, and test it with the broken state.
- **Simulated or platform:** In Colab the grants are lines in a file, and the refusal comes from your own function. Label those results as simulated. Only the platform lab shows a real service principal, a real refusal and a repaired run.
- **Acceptance evidence:** Baseline: The access check passes with the full list, and a run publishes a pack. Failure: The failed stage, the finished stages, and the error with identity, action and object. Recovery: An approved change with one purpose, and a continued run. Reconciliation: The pack is `pack-1530d1fc922d`. Isolation: No other principal and no other object changed. Negative test: The access check reports the broken state before the first stage starts.
- **Production lesson:** Recovery must preserve least-privilege access. Granting administrator privileges is not an acceptable solution.

### F4 — cross-environment deployment contamination (severity: Critical)
- **Ticket:** The Monday run is green and took its usual eight minutes. The clinics say that the prod pack still shows last week. At the same time a developer asks why the dev tables suddenly look "so real".
- **Evidence files:** `bundle-variables.json`, `deploy-environment.json`, `rendered-job.json`, `run-list.csv`, `table-history.csv`, `dev-access-log.csv` in fixtures/b2-ch29/F4/
- **Learner tasks:** (1) Save all six files before you change a deployment or a table. (2) Name the evidence that shows where the Monday run wrote, although its state is SUCCEEDED. (3) Follow the catalog value from the bundle to the deployed job, and find the place where it changed. (4) Contain: pause the prod job, and stop every further write into the wrong environment. (5) List each contaminated table with its version, its writer and its number of rows. Separate them from tables that only look suspicious. (6) Find out who read contaminated data, and say who must be informed. (7) Check for each contaminated table whether later valid work exists. Choose a recovery that keeps it. (8) Correct the deployment through review, and replay the week into prod. (9) Reconcile prod with the reference pack, and dev with its state before the incident plus its own later work. (10) Add a check that compares the target with every catalog of the rendered job before anything is written, and test it with the wrong pair.
- **Simulated or platform:** In Colab the deployment is a set of files, and the two catalogs are two folders. The rendering, the histories and the access log are simulated. The platform lab uses two real catalogs and a real job. It repeats the wrong catalog value with a job parameter and not with a bundle.
- **Acceptance evidence:** Baseline: The prod pack before the incident, and the state of the dev tables. Failure: A green run, an unchanged prod, and changed dev tables. Recovery: Prod rebuilt by a replay, and dev without the prod rows and with its own later work. Reconciliation: Prod has `pack-1530d1fc922d`; 170 appointments. Isolation: A list of the tables that were changed, and of those that were left alone. Negative test: The deployment check refuses the wrong pair, and nothing is written.
- **Production lesson:** A successful pipeline execution does not necessarily mean a successful business outcome.

## 4. Starter intent
The starter provides four prepared functions for each incident: make the baseline, inject the failure, save the evidence, and check a recovery. The learner module is a skeleton with the functions of the chapter. The injection is reproducible: the same fixture files give the same broken state in a fresh runtime.
## 5. Expected starter behavior (design intent)
The starter ends without a Python error and prints FAIL for the learner checks: evidence, triage, cause, recovery, reconciliation, negative test, report. The baseline and the injection checks print PASS. The completed module prints PASS for all.
## 6. Acceptance: the twelve criteria
Every incident must meet all twelve, with one evidence file for each:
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
## 7. Expected-evidence lines
F3 BASELINE PASS; F3 INJECTION PASS; F3 EVIDENCE PASS; F3 CAUSE PASS; F3 RECOVERY PASS; F3 RECONCILIATION PASS; F3 REPEAT PASS; F3 NEGATIVE TEST PASS; F3 REPORT PASS
F4 BASELINE PASS; F4 INJECTION PASS; F4 EVIDENCE PASS; F4 CAUSE PASS; F4 RECOVERY PASS; F4 RECONCILIATION PASS; F4 REPEAT PASS; F4 NEGATIVE TEST PASS; F4 REPORT PASS
VERIFY OK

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
- Platform lab (incidents F1 to F4 in catalogs of the lab): infra/b2-ch29, pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch29 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12, matched with the v0.12 chapter and fixtures. No code written or run.

## Fixtures and expected values (v0.12)

Fixture files, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch29/F3/current-grants.csv` | 6 | 339 | `62d84876f10fca9ed29f9482aa5ed9ffe57ee0b19eb4a02102cdad1371313eda` |
| `b2-ch29/F3/policy-change-log.csv` | 3 | 377 | `b90038cb8ccf6dd30a1cdd22c3e6ee57162ec58294ea060876ab4b78b3c246bc` |
| `b2-ch29/F3/required-access.json` | 47 | 995 | `b7e9813f305c45cf07204cbcf29d89868ac5ca62db8028e12f32429df4bcf311` |
| `b2-ch29/F3/stage-log.csv` | 4 | 437 | `4f705886e4d6be1861442c426f6453296a8751f120f2bbabeae86bdb76bbcf6f` |
| `b2-ch29/F4/bundle-variables.json` | 19 | 261 | `b890ee95f1b1ff7407057c1d5d02eec989e68445942bfc5c8c14cb79481f738d` |
| `b2-ch29/F4/deploy-environment.json` | 9 | 239 | `e111ff7ad223973125431d77f859d6a2c9bd8079e035f5c5a335e3202384a529` |
| `b2-ch29/F4/dev-access-log.csv` | 4 | 302 | `c1efe33bac911d6a00649a1c28bc662c4f72d3b7e839ebba8f5045ef1da2e053` |
| `b2-ch29/F4/rendered-job.json` | 9 | 195 | `02c7740e9e762f00b37b583a344c909c242db7589f23bf9a895fb004ac3d0c34` |
| `b2-ch29/F4/run-list.csv` | 2 | 174 | `065c15bc25fb1018a72c99eaccdfab3e01114da63253e6decec0eb84218f4956` |
| `b2-ch29/F4/table-history.csv` | 9 | 865 | `789bb8f637e7602c715077e93e5cbe314e27d65ccdb25a11d21f3593f7d7bbde` |

The values for the reconciliation are in the table "Derived expected values" of the chapter. The complete list, with the values that reveal a cause, is in answers.md and in FIXTURES-AND-DERIVATIONS-v0.12.md. Do not copy them into the learner notebook.
