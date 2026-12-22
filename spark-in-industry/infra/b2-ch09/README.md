# Lab b2-ch09: OPTIMIZE, VACUUM and time travel on a Delta table

Book 2, Chapter 9. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `delta_maintenance.py` and find the two table properties that switch automatic compaction off. Without them the platform may tidy the files before you can see the problem.
2. Run `bash up.sh`. It creates `b2_ch09_lab.silver` and uploads the 14 nights of loads as one CSV file.
3. Run `bash lab.sh`. The job appends the nights one by one, counts the files, runs `OPTIMIZE`, runs `VACUUM`, and reads an old version before and after.
4. In **Catalog**, open the table and read **History** from the bottom up: the creation, 14 writes, `OPTIMIZE`, and the vacuum entries.
5. In the evidence, compare `files_before_optimize` with `files_after_optimize`, and the two content hashes with each other.

## What to expect

- Fewer files after `OPTIMIZE`, and exactly the same 168 rows with the same content hash.
- `rows_at_first_append` is 12 both times. The vacuum removed nothing that is younger than the 7-day retention, so the old version can still be read.
- Numbers of files are read from your run. The chapter does not promise them, because the platform decides how many files a write makes.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `delta_maintenance.py` | fourteen nightly appends, then OPTIMIZE and VACUUM, with the evidence of each step |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `maintenance.json` | `lab.sh` | 9 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "OPTIMIZE", https://docs.databricks.com/aws/en/sql/language-manual/delta-optimize, read 23 December 2026
- Databricks, "VACUUM", https://docs.databricks.com/aws/en/sql/language-manual/delta-vacuum, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
