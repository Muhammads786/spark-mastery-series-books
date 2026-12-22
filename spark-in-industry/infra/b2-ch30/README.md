# Lab b2-ch30: A lost checkpoint, overlapping runs and leftovers

Book 2, Chapter 30. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Run `bash up.sh`. It uploads the two event files of Chapter 17, two leftover parts, and two jobs.
2. Run `bash lab.sh`. It works through F6, F7 and F8 in that order.
3. For F6, open **Catalog** > the volume > `checkpoints`, and compare the creation time of the folder `events` with the time of the first run.
4. For F7, open the run list of `b2-ch30-overlap`. Read the state of the second start and the job's setting for concurrent runs.
5. For F8, read `leftovers.json`: the list before the removal and the list after it.
6. Write one incident record for each failure, and score it with the rubric in Section 30.9.

## What to expect

- F6: 20 events are read a second time and the table still has 20 rows. The `MERGE` protected the table when the checkpoint was gone.
- F7: the second start does not run beside the first one. With one allowed run, Databricks skips or queues the second start, depending on the job's queue setting.
- F8: exactly two parts before, none after. Nothing else in `staging` was touched.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `stream_events.py` | the events stream of Chapter 17, used here to lose a checkpoint |
| `slow_task.py` | a task that stays busy for two minutes, so a second start meets a running job |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `overlap-job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `stream-1.json` | `lab.sh` | 5 |
| `stream-2.json` | `lab.sh` | 5 |
| `checkpoint.json` | `lab.sh` | 1 |
| `overlap.json` | `lab.sh` | 2 |
| `overlap-job.json` | `lab.sh` | 1 |
| `leftovers.json` | `lab.sh` | 2 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Structured Streaming checkpoints", https://docs.databricks.com/aws/en/structured-streaming/checkpoints, read 23 December 2026
- Databricks, "Configure Structured Streaming trigger intervals", https://docs.databricks.com/aws/en/structured-streaming/triggers, read 23 December 2026
- Databricks, "Configure and edit jobs" (maximum concurrent runs), https://docs.databricks.com/aws/en/jobs/configure-job, read 23 December 2026

## Notes

- F5, late events, is a question of event time and watermark. It is worked in Colab in Section 30.5.
- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
