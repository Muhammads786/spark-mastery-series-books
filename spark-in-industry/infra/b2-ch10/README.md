# Lab b2-ch10: Dev and prod catalogs with least privilege

Book 2, Chapter 10. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- An account-level CLI profile in `B2_ACCOUNT_PROFILE` and the account ID in `B2_DATABRICKS_ACCOUNT_ID`: `up.sh` gives you the Service Principal User role on the lab's own service principal, which a job's `run_as` setting needs.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Run `bash up.sh`. It creates two catalogs with the same shape, `b2_ch10_dev` and `b2_ch10_prod`, and one service principal, `b2-ch10-dev-sp`, with grants on dev only.
2. In **Catalog**, open `b2_ch10_dev` and read its **Permissions** tab. Then open the same tab on `b2_ch10_prod`: the service principal is not listed there.
3. Run `bash lab.sh`. It fills both catalogs with the same table, then runs one job as the dev identity. The job reads the dev table and tries to read the prod table.
4. Read the refused action in `.state/evidence/probe.json` and find which privilege the message names.
5. Write the smallest change that would allow the prod read, and explain in one sentence why you do not make it.

## What to expect

- 171 rows from dev and a permission error from prod, in one run, with one identity.
- `grants.json` shows `USE_CATALOG` for dev and an empty list for prod.
- The denial is caused by a missing grant and not by a missing table: you, as owner, can read both tables.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `setup_tables.py` | writes silver.appointments from the practice week into each named catalog |
| `probe.py` | what the job's own identity can and cannot do |
| `setup-job.json` | job definition; `up.sh` fills the names between double underscores |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `setup-run.json` | `lab.sh` | 2 |
| `run.json` | `lab.sh` | 2 |
| `grants.json` | `lab.sh` | 2 |
| `probe.json` | `lab.sh` | 5 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Roles for managing service principals", https://docs.databricks.com/aws/en/security/auth/access-control/service-principal-acl, read 23 December 2026
- Databricks CLI, "account access-control" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/account-access-control-commands, read 23 December 2026
- Databricks CLI, "grants" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/grants-commands, read 23 December 2026
- Databricks, "Unity Catalog privileges and securable objects", https://docs.databricks.com/aws/en/data-governance/unity-catalog/manage-privileges/privileges, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
