# Lab b2-ch04: A pinned runtime and a wheel on classic compute

Book 2, Chapter 4. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- A small node type name for your cloud in `B2_NODE_TYPE`. This is the only Databricks lab that starts classic compute, because the runtime of serverless compute cannot be chosen.
- `pip` on your computer, to build the wheel.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. List the node types with `databricks clusters list-node-types`, choose a small general-purpose one, and set `B2_NODE_TYPE`.
2. Run `bash up.sh`. It asks the workspace for the exact key of Databricks Runtime 18 LTS, puts that key into the job, builds the wheel, and uploads the wheel to the volume.
3. Open `.state/job.json` and find `spark_version`, the pin that `up.sh` wrote. Compare it with the runtime shown on the job's compute page.
4. Run `bash lab.sh`. The job cluster starts, runs the weekly pack, and terminates.
5. Open `.state/evidence/pack.json` and compare the three versions with the pins in Section 4.3.

## What to expect

- Spark 4.1.x and Python 3.12.x, the versions that the Databricks Runtime 18 LTS release notes list.
- `library_version` is `1.0.0`: the wheel in the volume is the one the job imported.
- The pack is `pack-1530d1fc922d`, the same as Book 1, on a different Spark version.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_rules/pyproject.toml` | build settings of the wheel |
| `healix_rules/healix_rules.py` | tests that run without Spark |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `pack.json` | `lab.sh` | 14 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Databricks Runtime 18 LTS", https://docs.databricks.com/aws/en/release-notes/runtime/18.0lts, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
