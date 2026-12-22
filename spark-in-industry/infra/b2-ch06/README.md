# Lab b2-ch06: A three-task job with a schedule and retries

Book 2, Chapter 6. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `job.json`. The tasks `bronze`, `silver` and `gold` correspond to `ingest`, `validate` with `transform`, and `publish` in the job of Section 6.3: the lab joins two short tasks into one.
2. Run `bash up.sh`. It creates the volume and inputs, uploads three Python files, and creates the job with a paused weekly schedule for Monday at 06:00 Sydney time.
3. In **Jobs & Pipelines**, open `b2-ch06-weekly`. Look at the task graph, then at the schedule, then at the retry setting of `bronze`.
4. Run `bash lab.sh`, which starts one run and waits for it.
5. Open the run and select each task in turn. Note its start time, duration and output.

## What to expect

- Three green tasks, each starting only after the one before it has ended.
- The schedule stays paused, so the lab cannot start runs after you leave.
- The pack from three tasks is `pack-1530d1fc922d`, the same as from one program.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `bronze.py` | task 1, landing to bronze |
| `silver.py` | task 2, bronze to silver |
| `gold.py` | task 3, silver to gold |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `tasks.json` | `lab.sh` | 2 |
| `job.json` | `lab.sh` | 3 |
| `pack.json` | `lab.sh` | 11 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
