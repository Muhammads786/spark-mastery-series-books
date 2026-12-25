# b2-hx-ch30-ex02 — Investigate and recover F7 and F8 (independent break-fix)
## 1. Identity
b2-hx-ch30-ex02 · Book 2 Chapter 30 · Independent break-fix · Verification: Colab; platform lab b2-ch30, pending real platform run.
## 2. Objective
Take F7 and F8 through the seven stages without guidance, and do experiments 30c and 30d.
## 3. Brief
An hourly table jumps back to an old number. A failed run leaves files in a shared folder.

### F7 — concurrent execution and inconsistent outputs (severity: Critical)
- **Ticket:** The attendance table is refreshed every hour. At 07:20 UTC it showed 110 attended appointments, which is right. At 07:25 it shows 107. Nobody changed the data. The ledger next to it adds up to 217.
- **Evidence files:** `schedule.json`, `run-log.csv`, `partition-writes.csv` in fixtures/b2-ch30/F7/
- **Learner tasks:** (1) Pause the schedule, and save the three files and both tables. (2) Draw a time line of the runs, and find the shared minutes. (3) For each write, note the run, the input version, the mode and the partition. (4) Explain why both tables are wrong in different ways. (5) Decide which input version is authoritative, and give the evidence. (6) Rebuild the affected partition once from that version, and correct the ledger. (7) Reconcile both tables with each other and with the authoritative input, and repeat the run. (8) Limit the job to one run at a time. Then find a way in which two runs could still happen. (9) Add a rule to the write itself, so that an older input cannot replace a newer one. (10) Test both controls: start two runs, and let a late run write last.
- **Simulated or platform:** One notebook cannot schedule two platform runs. Colab uses the log and replays the writes in order, so the scheduler is simulated. The platform lab starts two real runs of one job.
- **Acceptance evidence:** Baseline: The table after the last undisturbed run. Failure: The overlap, the order of the writes, and the two input versions. Recovery: One controlled run from the authoritative version. Reconciliation: 110 attended in the table, and one line with 110 in the ledger. Idempotency: The same run again changes nothing. Negative test: A second start does not run beside the first, and an older input is refused.
- **Production lesson:** Scheduling a pipeline does not guarantee execution isolation.

### F8 — partial writes and orphaned staging data (severity: High)
- **Ticket:** The weekly pack run lost a worker and failed. The second try failed too, with a different message. A colleague wants to empty the staging folder and start again. It is 07:10 UTC, and other jobs are at work.
- **Evidence files:** `job-log.csv`, `run-registry.csv`, `staging-files.csv` in fixtures/b2-ch30/F8/
- **Learner tasks:** (1) Save the listing, the registry and the log. (2) Explain why the first try and the second try failed for different reasons. (3) Give each staging file an owner: which run wrote it, and in which state is that run? (4) Sort the files into committed, live and orphaned, and give the evidence for each group. (5) Show with numbers what the second try has read. (6) Check that the published pack was not changed by either try. (7) Write the exact list of files that you will remove, and have it reviewed. Then remove only those. (8) Publish the pack once with a run that reads only its own files. (9) Reconcile the published rows, and prove that the files of the other jobs are unchanged. (10) Publish again, and show an equal result. (11) Change the design so that the cause cannot return, and prove it with a negative test.
- **Simulated or platform:** Files, folders and a registry are ordinary data, so Colab can do the whole recovery. The other job is simulated by its files. The platform lab does the same in a Unity Catalog volume.
- **Acceptance evidence:** Baseline: The published pack and the files of other runs, with their hashes. Failure: Both messages, and the rows that each try wrote and read. Recovery: A reviewed list, and a listing from before and after the removal. Reconciliation: 170 rows, equal to the expected content. Isolation: The committed and the live files have the same hashes as before. Negative test: The same fault, injected again, does not reach the output.
- **Production lesson:** Recovery requires understanding pipeline state, not simply deleting files and restarting.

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
F7 BASELINE PASS; F7 INJECTION PASS; F7 EVIDENCE PASS; F7 CAUSE PASS; F7 RECOVERY PASS; F7 RECONCILIATION PASS; F7 REPEAT PASS; F7 NEGATIVE TEST PASS; F7 REPORT PASS
F8 BASELINE PASS; F8 INJECTION PASS; F8 EVIDENCE PASS; F8 CAUSE PASS; F8 RECOVERY PASS; F8 RECONCILIATION PASS; F8 REPEAT PASS; F8 NEGATIVE TEST PASS; F8 REPORT PASS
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
- Platform lab (incidents F5 to F10 in a catalog of the lab): infra/b2-ch30, pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch30 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12, matched with the v0.12 chapter and fixtures. No code written or run.

## Fixtures and expected values (v0.12)

Fixture files, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch30/F7/partition-writes.csv` | 14 | 1093 | `bb46a2782fcdf7933f64589a393255dd2d284407709e7aee1b325d9a2c0d2e1a` |
| `b2-ch30/F7/run-log.csv` | 3 | 386 | `eac4c8310bdaa98c93f8efb7c96041e28e7fd902265cf0b069eef5f9cfc4bc53` |
| `b2-ch30/F7/schedule.json` | 8 | 208 | `fd9342dbc2be81e72051d4900a4bd94aa927ae76b97b5318005fde190c4634bb` |
| `b2-ch30/F8/job-log.csv` | 5 | 431 | `a681d63ef2f7b741ed6ccde012e5a60b2199b130a09d6797cfcc7a6eb2d1e977` |
| `b2-ch30/F8/run-registry.csv` | 4 | 482 | `3c8ad55d9f0a78451091e1163187068cbaea3863e16256fcfebc1f50f6f068fc` |
| `b2-ch30/F8/staging-files.csv` | 8 | 559 | `ee05c4226db5b10f93a35b392af9e625f1c4c73adcc1e35a2a524cc41ced236b` |

The values for the reconciliation are in the table "Derived expected values" of the chapter. The complete list, with the values that reveal a cause, is in answers.md and in FIXTURES-AND-DERIVATIONS-v0.12.md. Do not copy them into the learner notebook.
