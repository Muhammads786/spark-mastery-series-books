# Lab b2-ch13: A multi-task job with parameters

Book 2, Chapter 13. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `job.json`. The task `load` does the work of `ingest` and `cdc_apply` in Section 13.3, and `pack` does the work of `build_pack` and `publish`.
2. Run `bash up.sh`, then open `b2-ch13-weekly` in **Jobs & Pipelines**. Find the job parameter, the dependency arrow and the retry setting.
3. Run `bash lab.sh`. It starts two runs: one with the default week, and one with `week_start` set to a Tuesday.
4. Open the second run. Select the failed task and read the last lines of its output.
5. Choose **Repair run** on the failed run and look at which tasks it would run again. Cancel the dialog.

## What to expect

- The first run is green and publishes the reference pack.
- In the second run `load` succeeds and `pack` fails with `2026-03-31 is not a Monday`. A clear refusal is better than a wrong pack.
- Only `load` has a retry. Retrying `pack` with the same wrong parameter would fail again and hide the cause for longer.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `load.py` | task 1, landing to silver |
| `pack.py` | task 2, silver to the weekly pack |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `pack.json` | `lab.sh` | 11 |
| `job.json` | `lab.sh` | 4 |
| `refused-tasks.json` | `lab.sh` | 1 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Parameterize jobs", https://docs.databricks.com/aws/en/jobs/parameters, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
