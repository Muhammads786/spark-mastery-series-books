# Lab b2-ch05: Governed tables, their details and their history

Book 2, Chapter 5. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- Permission to create a SQL warehouse. The lab uses the smallest size with a 10-minute auto stop.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Run `bash up.sh`. It creates the catalog `b2_ch05_lab` with the schemas `silver` and `gold`, a volume with the inputs, one small SQL warehouse, and the job.
2. Run `bash lab.sh`. The job writes the pack as files, and writes `silver.appointments` and `gold.weekly_pack` as tables. The warehouse then queries the tables.
3. In **Catalog**, open `b2_ch05_lab` > `silver` > `appointments`. Read the **Overview**, **Details** and **History** tabs.
4. Compare the owner, the format and the storage location on **Details** with what a folder of files could tell you.
5. Run `bash lab.sh` a second time and reload **History**.

## What to expect

- `silver.appointments` has 171 rows and `gold.weekly_pack` has 4, one for each clinic.
- The status counts from SQL agree with the counts that the job made.
- After the second run the history has a new version and the rows are the same. The table remembers the overwrite; the folder of files does not.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `pack.json` | `lab.sh` | 12 |
| `status-counts.json` | `lab.sh` | 2 |
| `history.json` | `lab.sh` | 3 |
| `details.json` | `lab.sh` | 2 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "SQL Statement Execution API", https://docs.databricks.com/aws/en/dev-tools/sql-execution-tutorial, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
