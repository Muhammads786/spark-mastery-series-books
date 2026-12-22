# Lab b2-ch08: First run in the workspace, compared by SHA-256

Book 2, Chapter 8. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- Python 3.11 or later on your computer, to read the TOML configuration.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Sign in to the workspace and find four places in the sidebar: **Workspace**, **Catalog**, **Jobs & Pipelines** and **Compute**.
2. Read `book2.toml`, then run `bash up.sh`. The code goes to the workspace folder `/Shared/b2-ch08`; the data goes to the volume.
3. In **Workspace**, open `/Shared/b2-ch08/healix_job.py` and find the function `validate`. It is the rule set from Book 1, Chapter 34.
4. Run `bash lab.sh`, then open the run in **Jobs & Pipelines** and read its output and its duration.
5. Compare `manifest_sha256` in `.state/evidence/pack.json` with the value that your Colab run of this chapter printed.

## What to expect

- The output line `PUBLISHED pack-1530d1fc922d`.
- The same 64-character manifest value in Colab and in Databricks. If it differs, compare the three table hashes first: they show which table changed.
- No path in the code: the configuration and the job's parameters supply every path.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `book2.toml` | lab configuration |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `config.json` | `lab.sh` | 1 |
| `pack.json` | `lab.sh` | 11 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
