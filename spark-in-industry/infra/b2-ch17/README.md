# Lab b2-ch17: An events stream that stops and restarts

Book 2, Chapter 17. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `stream_events.py`. Find the checkpoint folder, the trigger `availableNow`, which reads what is there and then stops, and the `MERGE` that inserts each `event_id` once.
2. Run `bash up.sh`. The events folder is still empty.
3. Run `bash lab.sh`. It delivers one file at a time and starts the job after each delivery, so every run is a stop and a restart. A fourth run has no new file.
4. In **Catalog**, open the volume `files` > `checkpoints` > `events` and look at the folder names. Do not edit or delete anything there.
5. Put the four evidence files side by side and follow two numbers: rows read, and rows in the table.

## What to expect

- Rows read: 10, 10, 2 and 0. Rows in the table: 10, 20, 20 and 20.
- Each restart reads only new files, because the checkpoint remembers the old ones.
- The two redelivered events are read, since they came in a new file, and are not stored twice, since the write is idempotent. The checkpoint and the `MERGE` do different jobs, and you need both.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `stream_events.py` | an events stream with a checkpoint and an idempotent write |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `stream-1.json` | `lab.sh` | 5 |
| `stream-2.json` | `lab.sh` | 5 |
| `stream-3.json` | `lab.sh` | 5 |
| `stream-4.json` | `lab.sh` | 5 |
| `restarts.json` | `lab.sh` | 1 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Structured Streaming checkpoints", https://docs.databricks.com/aws/en/structured-streaming/checkpoints, read 23 December 2026
- Databricks, "Configure Structured Streaming trigger intervals", https://docs.databricks.com/aws/en/structured-streaming/triggers, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
