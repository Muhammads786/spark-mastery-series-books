# b2-hx-ch30-ex01 — Investigate and recover F5 and F6 (guided)
## 1. Identity
b2-hx-ch30-ex01 · Book 2 Chapter 30 · Guided · Verification: Colab; platform lab b2-ch30, pending real platform run.
## 2. Objective
Take F5 and F6 through the seven stages, and do experiments 30a and 30b.
## 3. Brief
A clinic doubts a report that was already sent. A stream has stopped, and the runbook has only one line.

### F5 — late-arriving events and published report correction (severity: High)
- **Ticket:** The attendance report for the week of 30 March went out on 6 April at 06:04 UTC with 16 check-ins. At noon the Brisbane clinic calls: "We had more patients than your report says." No run failed.
- **Evidence files:** `events.csv`, `published-report.csv`, `report-settings.json` in fixtures/b2-ch30/F5/
- **Learner tasks:** (1) Save the events, the published report and the settings. (2) Rebuild the published numbers from the events that were known at the cut-off. Decide whether the report was wrong or incomplete. (3) Separate the late events into three groups: inside the watermark delay, beyond it, and outside the reported week. (4) Find out how many check-ins each clinic is missing, and how a count of every delivered line would go wrong. (5) Contain: tell the readers that the report is preliminary, without a new number that you cannot prove yet. (6) Backfill the missing events by their ID, for the affected week only. (7) Publish a corrected version beside the first one. Record what changed, why, and who must be told. (8) Reconcile both versions with the events, and repeat the backfill. (9) Define a policy: how long do you wait, when do you correct, and who is told? (10) Add a completeness check that finds a published report with missing events, and test it with version 1.
- **Simulated or platform:** The events and the reports are data, so the reconciliation in Colab is real. A stream with a watermark can also run in Colab. The distribution list is simulated: no message is sent.
- **Acceptance evidence:** Baseline: The published numbers, rebuilt from the events that were known at the cut-off. Failure: The missing events, in three groups. Recovery: Version 2 beside version 1, with a correction record. Reconciliation: 22 check-ins, each event once, and the totals of the four clinics. Idempotency: A repeated backfill changes no number. Negative test: The completeness check marks version 1 as incomplete.
- **Production lesson:** Watermarking manages streaming state and late-data processing; it is not a substitute for a business-level reconciliation policy.

### F6 — checkpoint loss and controlled stream recovery (severity: Critical)
- **Ticket:** The events stream stopped on 7 April at 04:00 UTC. The table still has rows, and new files keep arriving. The runbook has one line: "Delete the checkpoint and restart."
- **Evidence files:** `landing/`, `destination-table.csv`, `destination-commits.csv`, `checkpoint-listing.txt`, `operations-log.csv`, `after-recovery/events-06.json` in fixtures/b2-ch30/F6/
- **Learner tasks:** (1) Stop every automatic restart, and save the listings, the logs and the table history. (2) Explain what the checkpoint knew, and which of that you can still find in other places. (3) Find the last batch that was committed, and the source files that it does not cover. (4) Find out what removed or damaged the checkpoint, and whether it can happen again tonight. (5) Test the runbook's restart in an isolated copy of the table. Count rows and distinct events. (6) Work out what would be lost if the stream started only at new files. (7) Choose a recovery that depends on the source and the sink, and not on the lost folder. Give it a new checkpoint. (8) Reconcile the table with the source: every distinct event once, none missing, none extra. (9) Deliver the next file, and show that the stream continues normally. Run it once more without new files. (10) Add a control that refuses a start without a checkpoint when the table already has rows, and test it. (11) Rewrite the runbook line.
- **Simulated or platform:** A stream with files, a checkpoint and a Delta table runs in Colab. The storage job in the log is simulated. The platform lab repeats the loss in a volume on Databricks.
- **Acceptance evidence:** Baseline: The committed batches and the rows before the loss. Failure: The damage of the simple restart, measured in a copy. Recovery: A new checkpoint, a full read of the source, and an idempotent write. Reconciliation: 19 distinct events, 19 rows, and no missing file; 22 after the next file. Isolation: The copy and its checkpoint are removed; the source folder is unchanged. Negative test: A start without a checkpoint is refused while the table has rows.
- **Production lesson:** Deleting a checkpoint and restarting a stream does not, by itself, guarantee duplicate-free recovery. Reliable recovery depends on replayable sources and suitable sink behavior.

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
F5 BASELINE PASS; F5 INJECTION PASS; F5 EVIDENCE PASS; F5 CAUSE PASS; F5 RECOVERY PASS; F5 RECONCILIATION PASS; F5 REPEAT PASS; F5 NEGATIVE TEST PASS; F5 REPORT PASS
F6 BASELINE PASS; F6 INJECTION PASS; F6 EVIDENCE PASS; F6 CAUSE PASS; F6 RECOVERY PASS; F6 RECONCILIATION PASS; F6 REPEAT PASS; F6 NEGATIVE TEST PASS; F6 REPORT PASS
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
| `b2-ch30/F5/events.csv` | 28 | 2094 | `d1125aac43b6c87500601b306dd702a82030ffc191efd643f04ff71e49044f26` |
| `b2-ch30/F5/published-report.csv` | 4 | 59 | `2c5376e60839230250c6a9ba42760ef0f20d40be1b4a8fd696d41a22fbc03164` |
| `b2-ch30/F5/report-settings.json` | 12 | 296 | `8f04d1ba85fe44d705691ab81fb06436aa390225708fac7faab26632a0c754ae` |
| `b2-ch30/F6/after-recovery/events-06.json` | 4 | 568 | `ab7094320d184efccfdc0cfe1ea6a54c5a1a756628653ad7838fb56cf29d55c1` |
| `b2-ch30/F6/checkpoint-listing.txt` | 9 | 467 | `0e7edd0d001a23bca5575f0a3651864854257dd69b2a9d2aaab3799dfceef609` |
| `b2-ch30/F6/destination-commits.csv` | 3 | 154 | `9ac4767e6a93749015debfb265deb348dc30a7bc98c27618615eeca7dafe12cb` |
| `b2-ch30/F6/destination-table.csv` | 12 | 392 | `5cc95093d5902c67146f4093a8c5be03c6b73b17b263c4c34b980c6846e4bc08` |
| `b2-ch30/F6/landing/events-01.json` | 4 | 568 | `309e2fcc00b283c70ef4ab36bea4f25d6567a903a915dd83e67150c179c431f9` |
| `b2-ch30/F6/landing/events-02.json` | 4 | 568 | `49740d30f07fbf45afc41307e495b2418fffb1d4e1b02b39b971f349b57c7d25` |
| `b2-ch30/F6/landing/events-03.json` | 4 | 568 | `a376fbee0781c6de4e97ef525bdeaffbd7a21284760871b90e43c431615a769a` |
| `b2-ch30/F6/landing/events-04.json` | 4 | 568 | `1db72afb7ece63ef1018880035a64d3e4d5e98fcedee7b1ce735c16ea0e685d3` |
| `b2-ch30/F6/landing/events-05.json` | 4 | 568 | `f7daba6204aed9e7e056e5314659edbe50bae7aa753fb20d19dd50af0918ad6a` |
| `b2-ch30/F6/operations-log.csv` | 4 | 359 | `65b163f99c23ef7c2496618840ec983c358ac63f16e283a40f7fa7693c9894cb` |

The values for the reconciliation are in the table "Derived expected values" of the chapter. The complete list, with the values that reveal a cause, is in answers.md and in FIXTURES-AND-DERIVATIONS-v0.12.md. Do not copy them into the learner notebook.
