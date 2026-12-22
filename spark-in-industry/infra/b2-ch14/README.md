# Lab b2-ch14: One bundle, two targets

Book 2, Chapter 14. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `databricks.yml` beside the listing in Section 14.3. It has the same two variables, `catalog` and `lake_root`, and the same two targets. The lab adds the task, its environment and the lab names.
2. Run `bash up.sh`. It creates `b2_ch14_dev` and `b2_ch14_prod` with the inputs, then validates the bundle for both targets. Nothing is deployed yet.
3. Run `bash lab.sh`. For each target it deploys the bundle, reads the deployed job's ID from the bundle summary, runs the job, and downloads the evidence.
4. In **Jobs & Pipelines**, open both jobs side by side. Compare their names, their parameters and their **Source** or deployment notice.
5. Change the prod job's name in the console and run `databricks bundle deploy --target prod` again. Look at the name afterwards.

## What to expect

- Two jobs from one file: `[dev <your name>] b2-ch14-healix-weekly` and `b2-ch14-healix-weekly`.
- The same pack in both catalogs, because only the paths differ and not the code.
- The console change is gone after the second deployment. The file is the source of truth.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `databricks.yml` | bundle with the targets dev and prod |
| `src/healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run-dev.json` | `lab.sh` | 2 |
| `run-prod.json` | `lab.sh` | 2 |
| `job-dev.json` | `lab.sh` | 3 |
| `job-prod.json` | `lab.sh` | 3 |
| `pack-dev.json` | `lab.sh` | 11 |
| `pack-prod.json` | `lab.sh` | 11 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Declarative Automation Bundles", https://docs.databricks.com/aws/en/dev-tools/bundles/, read 23 December 2026
- Databricks, "Bundle deployment modes", https://docs.databricks.com/aws/en/dev-tools/bundles/deployment-modes, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
