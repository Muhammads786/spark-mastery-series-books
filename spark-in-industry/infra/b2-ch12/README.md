# Lab b2-ch12: Three nights of changes applied with MERGE

Book 2, Chapter 12. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `apply_changes` in `cdc_merge.py`. Find the condition that stops an old change from overwriting a newer one, and the line that marks a delete.
2. Run `bash up.sh`, then `bash lab.sh`. The job loads the starting table, applies three nights in order, and applies the third night once more.
3. In **Catalog**, open `b2_ch12_lab` > `silver` > `appointments_cdc` and read **History**: one creation and a `MERGE` for each night.
4. Compare the live rows of each night in `.state/evidence/cdc.json` with the expected table in Section 12.3.
5. Find appointment `A12-007` in the evidence and explain why its status is still `attended`.

## What to expect

- 12, 13 and 13 live rows after nights 1, 2 and 3.
- `A12-003` and `A12-009` are marked as deleted. They are still in the table, so an audit can find them.
- `replay_changed_rows` is 0: applying the same file again changes nothing.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `cdc_merge.py` | change files applied with MERGE, deletes kept as marked rows, and one replay |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `cdc.json` | `lab.sh` | 8 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "MERGE INTO", https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
