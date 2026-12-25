# b2-hx-ch30-ex03 — Capstone: F9, F10 and the final defense (independent)
## 1. Identity
b2-hx-ch30-ex03 · Book 2 Chapter 30 · Independent capstone and defense · Verification: Colab; platform lab b2-ch30, pending real platform run.
## 2. Objective
Investigate F9 and F10 through the seven stages, do experiments 30e and 30f, and write the final defense of all ten incidents.
## 3. Brief
Two tickets in which nothing has failed: a green report with wrong numbers, and a green job that gets slower. Then the written defense for the operations director.

### F9 — silent data quality failure (capstone) (severity: Critical)
- **Ticket:** The attendance report of 6 April is green: all tasks succeeded, no errors, no warnings. Two clinic managers say that their numbers are far too low. The other two are content.
- **Evidence files:** `run-log.csv`, `appointments.csv`, `transform.sql`, `front-desk-totals.csv` in fixtures/b2-ch30/F9/
- **Learner tasks:** (1) Save the input, the SQL file, the output and the log. (2) Prove that the report is wrong with a source that the pipeline does not produce. (3) Measure the difference for each clinic, and describe the pattern before you look for a cause. (4) Count the rows at each step of the transformation. Find the step where valid rows disappear. (5) Name the rows that disappear, and the value that they have in common. (6) Explain why neither the SQL statement nor the run raised an error. (7) Contain: withdraw the report, and tell the readers which clinics are affected. (8) Correct the logic, so that it keeps what the release wanted to achieve. (9) Rebuild the report, compare it with the front desk, clinic by clinic, and repeat the run. (10) Add a quality gate between the transformation and the publication. Show that it stops the original statement. (11) Say which other statements in the pipeline could have the same weakness.
- **Simulated or platform:** The transformation is Spark SQL, and the result in Colab is real. The front desk totals are a fixture file that stands for a second system. The platform lab runs the same statement as a job.
- **Acceptance evidence:** Baseline: The same statement gives the right report for the data of the time before. Failure: A green run, and a difference for each clinic. Recovery: A corrected statement that still excludes what the release wanted to exclude. Reconciliation: 170 scheduled and 110 attended, equal to the front desk for all four clinics. Idempotency: A second run gives an identical report. Negative test: The gate stops the original statement, and the published report stays unchanged.
- **Production lesson:** A green pipeline is not necessarily a correct pipeline.

### F10 — Spark resource exhaustion and data skew (capstone) (severity: High)
- **Ticket:** A job counts kiosk pings for each clinic. Last week it was quick. This week almost all tasks finish early, and a few tasks do not. Somebody suggests a cluster of twice the size.
- **Evidence files:** `job-settings.json`, `kiosks.csv`, `pings-week-1.csv`, `pings-week-2.csv` in fixtures/b2-ch30/F10/
- **Learner tasks:** (1) Write the business result of both weeks for each clinic. It is the reference that no optimization may change. (2) Record the baseline: rows, partitions, the largest partition, shuffle and time for week 1. (3) Run week 2 with the same settings, and record the same metrics. (4) Open the stage in the Spark UI, and compare the median task with the largest task. (5) Read the physical plan. Name the join, the exchange and the partitioning key. (6) Find the distribution of the key, and explain why more workers would or would not help. (7) Choose at least one change that divides the work, and one that avoids the shuffle. Predict the largest partition for each. (8) Run both, with nothing else changed, and compare plans and metrics. (9) Prove that the business result is identical. (10) Repeat each measurement, and report the range and not only the best time. (11) Add a check of the key distribution before the join, and test it with week 2.
- **Simulated or platform:** The plan, the partitions and the Spark UI are real in Colab, on one small machine. Times from Colab say nothing about a cluster. Serverless compute on Databricks has no Spark UI; there you use the query profile (Databricks, "Serverless compute limitations", https://docs.databricks.com/aws/en/compute/serverless/limitations, read 23 December 2026). The memory failure itself is not forced: you show the risk with the size of the largest partition.
- **Acceptance evidence:** Baseline: Metrics and result of week 1. Failure: The largest partition, the task times and the plan for week 2. Recovery: One change at a time, with its plan. Reconciliation: 1,000,000 pings, and identical totals for the four clinics before and after. Performance: A smaller largest partition, and measured times from your own runs. Negative test: The distribution check stops week 2 before the join.
- **Production lesson:** Inspect metrics and query plans, identify skew, optimize, and prove improved performance with unchanged business results.

## 4. Starter intent
The starter provides four prepared functions for each incident: make the baseline, inject the failure, save the evidence, and check a recovery. The learner module is a skeleton with the functions of the chapter. The injection is reproducible: the same fixture files give the same broken state in a fresh runtime. For F10 the learner records plans, partition sizes and times from his or her own run. The starter prints no expected time.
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
F9 BASELINE PASS; F9 INJECTION PASS; F9 EVIDENCE PASS; F9 CAUSE PASS; F9 RECOVERY PASS; F9 RECONCILIATION PASS; F9 REPEAT PASS; F9 NEGATIVE TEST PASS; F9 REPORT PASS
F10 BASELINE PASS; F10 INJECTION PASS; F10 EVIDENCE PASS; F10 CAUSE PASS; F10 RECOVERY PASS; F10 RECONCILIATION PASS; F10 REPEAT PASS; F10 NEGATIVE TEST PASS; F10 REPORT PASS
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
| `b2-ch30/F9/appointments.csv` | 174 | 7568 | `b008dc854085dde5b3356847cf5840a2a92992e8bb8c9f547099432d0af8aafa` |
| `b2-ch30/F9/front-desk-totals.csv` | 4 | 85 | `d5a182d94338d24073172c0ef24a92502d9e53df59cd4f7c8a20013974dd7a0d` |
| `b2-ch30/F9/run-log.csv` | 3 | 239 | `e887339003683d8ad6f9aae1fec74316125580bba9136b77450d6dd55dcf2883` |
| `b2-ch30/F9/transform.sql` | 8 | 323 | `42f700d25c9f124d62ab34b598fe2095f765ea9c4d96d15eeae1d73aa470e42f` |
| `b2-ch30/F10/job-settings.json` | 5 | 144 | `4d0af1c9051602a9326569fc552b53805ef5bb3c128f900bf57e514a0158692c` |
| `b2-ch30/F10/kiosks.csv` | 40 | 544 | `1499820870df37ad07ffd61a4cc08fc7cbb7a55e0acc603e0fefd4654daadd41` |
| `b2-ch30/F10/pings-week-1.csv` | 40 | 496 | `dd90599325c9619098631b935876a1508f53236a9910c07702329d3d072d1889` |
| `b2-ch30/F10/pings-week-2.csv` | 40 | 458 | `e94b6babd97f6b3b4723e3cfeb2bcac0e490596b6712db5badbf0de4536fb0ba` |

The values for the reconciliation are in the table "Derived expected values" of the chapter. The complete list, with the values that reveal a cause, is in answers.md and in FIXTURES-AND-DERIVATIONS-v0.12.md. Do not copy them into the learner notebook.

## The final defense and its rubric

The defense covers F1 to F10, and each incident report answers the seven questions of Section 28.5.13. The rubric:

| Competency | Weight | Full marks when |
|---|---|---|
| Detection and evidence collection | 15% | The symptom is exact, and the evidence was saved before anything was changed |
| Root cause analysis | 20% | The cause explains all evidence, and another likely cause is ruled out with a file |
| Containment | 10% | Harm stopped early, nothing was destroyed, and the right people were told |
| Technical recovery | 20% | The cause is removed, and the steps are controlled, repeatable and limited in scope |
| Data reconciliation and validation | 20% | Recovered data equals an independent result, and a repeat changes nothing |
| Preventive engineering | 10% | A control exists, has an owner, and stopped the original failure in a test |
| Incident documentation | 5% | All seven questions are answered in words that the director understands |
| **Total** | **100%** | |

**The passing rule.** Passing requires proving recovered data integrity, not merely getting the pipeline to run. A report with 0 points for data reconciliation and validation does not pass, whatever its total is. For all others the passing mark is 70%.

Give each competency a share of its weight: 0%, 25%, 50%, 75% or 100%. Then add the points.
