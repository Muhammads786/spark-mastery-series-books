# Lab b2-ch11: Row filter, column mask and the audit trail

Book 2, Chapter 11. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- For the audit step only: `SELECT` on `system.access.audit`, which an account administrator can grant.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read the two `CREATE OR REPLACE FUNCTION` statements in `governance.py`. The first returns true or false for a row; the second returns the value that a reader is allowed to see.
2. Run `bash up.sh`, then `bash lab.sh`. The job attaches both functions to `silver.appointments`, gives you one role after another in a mapping table, and queries the same table each time.
3. In **Catalog**, open `b2_ch11_lab` > `silver` > `appointments` and find the row filter and the masked column in the table's details.
4. Compare the row counts in `.state/evidence/policies.json` with the table of roles in Section 11.3.
5. Open a SQL editor, paste `audit_query` from the evidence, and run it. Audit records arrive with a delay, so an empty answer soon after the run is not a failure: note the time and try again later.

## What to expect

- Managers see 42, 43, 43 and 42 rows, each for one clinic; the numbers add up to 170.
- Analysts see all 170 rows with 170 masked patient identifiers; `data-team` sees none masked.
- The role `no-role` sees no rows. A user whom nobody has mapped gets nothing, which is the safe default.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `governance.py` | a row filter and a column mask, tested once for each role |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `policies.json` | `lab.sh` | 15 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Row filters and column masks", https://docs.databricks.com/aws/en/data-governance/unity-catalog/filters-and-masks/, read 23 December 2026
- Databricks, "Audit log system table", https://docs.databricks.com/aws/en/admin/system-tables/audit-logs, read 23 December 2026

## Notes

- The audit records are an observation, not a `verify.sh` check, because the system table is filled with a delay that the lab cannot control.
- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
