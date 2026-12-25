# Lab b2-ch30: Six incidents, F5 to F10, on the platform

Book 2, Chapter 30. Platform: Databricks. Draft v0.12, 23 December 2026. **Not run:** the scripts passed static checks only.

> **This lab contains the worked solution.** The scripts create each failure, recover it and test the control, so their names, comments and rules reveal the causes. Investigate the incidents in the Colab exercises first, and open this folder afterwards.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Finish your own diagnosis of F5 to F10 with exercises 1 to 3, and write down the cause that your evidence supports.
2. Run `bash up.sh`, then `bash lab.sh`. The script works through F5 to F10 in order. F7 waits seven minutes on purpose, because two runs must overlap.
3. For F6, compare `f6-inject.json` with `f6-recover.json`: the same files, the same missing checkpoint, and two different numbers of rows.
4. For F7, open the run list of `b2-ch30-refresh` in **Jobs & Pipelines**. Find the two runs that overlapped, and then the second start that did not run beside the first.
5. For F10, open the query profile of the inject run and of the recover run, and compare the largest partition in the two evidence files. Serverless compute has no Spark UI, so the task view of the Spark UI belongs to the Colab exercise.
6. Run `bash verify.sh`. Then complete one post-incident report for each incident and score it with the rubric of Section 30.9.

## What to expect

- F5: version 1 stays at 16 check-ins, and version 2 has 22.
- F6: a simple restart on a copy stores 32 rows for 19 events. The recovery stores 19.
- F7: the slow run writes last and leaves 107. The recovery publishes 110, and a run with the older input is refused.
- F8: four orphaned files are removed, and four files of other runs stay untouched.
- F9: a green run publishes 82 attended appointments, and the front desk has 110. The gate stops the faulty statement.
- F10: the largest partition falls below 300,000 rows, and the four clinic totals do not change. The times are recorded and have no limit, because they depend on the compute.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `incidents_ops.py` | F5, F8, F9 and F10: baseline, injection, recovery and negative test |
| `ops-job.json` | job definition for these four incidents |
| `stream_events.py` | F6: the events stream, with a plain append or a merge, and with a control for a missing checkpoint |
| `events-job.json` | job definition for the stream |
| `partition_task.py` | F7: one run of the hourly refresh, with a control for the input version |
| `overlap-job.json` | job definition for the refresh; `lab.sh` lowers its limit for concurrent runs during the recovery |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `f5-baseline.json` | `lab.sh` | 2 |
| `f5-inject.json` | `lab.sh` | 2 |
| `f5-recover.json` | `lab.sh` | 7 |
| `f5-negative-error.json` | `lab.sh` | 1 |
| `f5-negative-run.json` | `lab.sh` | 2 |
| `f6-baseline.json` | `lab.sh` | 3 |
| `f6-inject.json` | `lab.sh` | 4 |
| `f6-negative-error.json` | `lab.sh` | 2 |
| `f6-recover.json` | `lab.sh` | 4 |
| `f6-continue.json` | `lab.sh` | 2 |
| `f6-repeat.json` | `lab.sh` | 2 |
| `f7-baseline.json` | `lab.sh` | 3 |
| `f7-overlap.json` | `lab.sh` | 1 |
| `f7-inject.json` | `lab.sh` | 5 |
| `f7-job.json` | `lab.sh` | 1 |
| `f7-recover.json` | `lab.sh` | 5 |
| `f7-negative-overlap.json` | `lab.sh` | 1 |
| `f7-negative-error.json` | `lab.sh` | 1 |
| `f7-negative.json` | `lab.sh` | 4 |
| `f8-baseline.json` | `lab.sh` | 2 |
| `f8-inject.json` | `lab.sh` | 2 |
| `f8-inject-run.json` | `lab.sh` | 2 |
| `f8-rerun.json` | `lab.sh` | 3 |
| `f8-rerun-error.json` | `lab.sh` | 1 |
| `f8-recover.json` | `lab.sh` | 7 |
| `f8-negative.json` | `lab.sh` | 2 |
| `f9-baseline.json` | `lab.sh` | 2 |
| `f9-inject.json` | `lab.sh` | 2 |
| `f9-inject-run.json` | `lab.sh` | 2 |
| `f9-recover.json` | `lab.sh` | 5 |
| `f9-negative-error.json` | `lab.sh` | 1 |
| `f9-negative.json` | `lab.sh` | 1 |
| `f10-baseline.json` | `lab.sh` | 3 |
| `f10-inject.json` | `lab.sh` | 4 |
| `f10-recover.json` | `lab.sh` | 6 |
| `f10-negative-error.json` | `lab.sh` | 1 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group (run-now, update, repair-run), https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Structured Streaming checkpoints", https://docs.databricks.com/aws/en/structured-streaming/checkpoints, read 23 December 2026
- Databricks, "Use foreachBatch to write to arbitrary data sinks", https://docs.databricks.com/aws/en/structured-streaming/foreach, read 23 December 2026
- Databricks, "Configure Structured Streaming trigger intervals", https://docs.databricks.com/aws/en/structured-streaming/triggers, read 23 December 2026
- Databricks, "Configure and edit jobs" (maximum concurrent runs), https://docs.databricks.com/aws/en/jobs/configure-job, read 23 December 2026
- Databricks, "Serverless compute limitations", https://docs.databricks.com/aws/en/compute/serverless/limitations, read 23 December 2026
- Apache Spark, "Performance Tuning", https://spark.apache.org/docs/latest/sql-performance-tuning.html, read 23 December 2026
- Apache Spark, "NULL Semantics", https://spark.apache.org/docs/latest/sql-ref-null-semantics.html, read 23 December 2026

## Notes

- `lab.sh` takes an optional list of incidents, for example `bash lab.sh F3`. The full `verify.sh` passes only when all incidents have run. To repeat an incident from a clean state, run `down.sh` and `up.sh` first.
- The exercises simulate the scheduler, the listings and the checkpoint loss in one Colab session. This lab uses a real job scheduler, a real volume and real runs. Only evidence from this lab may be called platform evidence.
- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
