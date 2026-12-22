# Lab b2-ch02: A job that runs as a service principal

Book 2, Chapter 2. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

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

1. Read `job.json` and find `run_as`. That one setting decides whose permissions the job uses.
2. Run `bash up.sh`. It creates the service principal `b2-ch02-job-sp`, grants it `USE CATALOG`, `SELECT` on the schema `silver` and access to the lab volume, and grants it nothing on the schema `restricted`.
3. In the workspace, open **Jobs & Pipelines**, open `b2-ch02-identity-job`, and find the **Run as** field.
4. Run `bash lab.sh`. It creates the two tables as you, then runs the probe job as the service principal. The probe reads `silver.appointments` and then tries to read `restricted.facilities`.
5. Open `.state/evidence/probe.json`. Compare `principal` with the service principal's application ID, and read the message of the refused action.

## What to expect

- The run succeeds, although one action inside it was refused: the probe records the refusal as evidence.
- `read.result` is 171, the silver rows of the practice week.
- `denied_action.denied` is `true` and the message names a missing permission. Any other error, such as a missing table, does not count as a denial and fails the check.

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
| `identity.json` | `lab.sh` | 1 |
| `probe.json` | `lab.sh` | 5 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Roles for managing service principals", https://docs.databricks.com/aws/en/security/auth/access-control/service-principal-acl, read 23 December 2026
- Databricks CLI, "account access-control" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/account-access-control-commands, read 23 December 2026
- Databricks CLI, "grants" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/grants-commands, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
