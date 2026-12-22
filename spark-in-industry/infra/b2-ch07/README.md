# Lab b2-ch07: A budget alert, tags, and a proven cleanup

Book 2, Chapter 7. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- An account-level CLI profile in `B2_ACCOUNT_PROFILE`, with permission to manage budgets, and an address for the alert in `B2_ALERT_EMAIL`.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `budget.json`. It asks for an email when list-price spending on resources tagged `lab=b2-ch07` passes 10 US dollars in a month.
2. Run `bash up.sh`. The budget is created first, before anything that can cost money.
3. In the account console, open **Usage**, then **Budgets**, and find `b2-ch07-budget` with its filter and its threshold.
4. Run `bash lab.sh`. It reads the budget back and runs one small tagged job.
5. Run `bash down.sh`, and watch it list the budget with the other resources. The budget is an account-level object, so a cleanup that looks only at the workspace would miss it.

## What to expect

- The budget shows the tag filter and one email alert. An alert reports spending; it does not stop anything.
- The job page shows the tags `lab`, `book` and `chapter`.
- The last line of `down.sh` says `TEARDOWN PASSED`, and the budget is gone from the console.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `budget.json` | budget and alert definition |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `budget.json` | `lab.sh` | 5 |
| `run.json` | `lab.sh` | 2 |
| `job.json` | `lab.sh` | 2 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks CLI, "account budgets" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/account-budgets-commands, read 23 December 2026
- Databricks, "Create and monitor budgets", https://docs.databricks.com/aws/en/admin/account-settings/budgets, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
