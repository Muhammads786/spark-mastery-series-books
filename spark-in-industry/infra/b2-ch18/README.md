# Lab b2-ch18: A failed run, its notification and the alert record

Book 2, Chapter 18. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- An address that receives the failure email, in `B2_ALERT_EMAIL`.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `job.json` and find `email_notifications`. The job tells one address about failures and says nothing about successes.
2. Run `bash up.sh`, then `bash lab.sh`. The first run is normal. The second is told to read a folder that does not exist.
3. Open the failure email. Note when it arrived, which run it names, and what it does not tell you.
4. In **Jobs & Pipelines**, open the failed run and find the first error in the output. It names the missing path.
5. Read `alert` in `.state/evidence/history.json`. It has what an on-call person needs first: what failed, when, the run to open, and the next step.

## What to expect

- Two runs in the history: one `SUCCESS`, one `FAILED`.
- One email, for the failure only.
- A notification covers a run that failed. It cannot cover a run that never started, or a run that succeeded with no rows; Section 18.3 checks those two with the expected schedule and the row counts.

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
| `run-good.json` | `lab.sh` | 2 |
| `pack.json` | `lab.sh` | 11 |
| `run-failed.json` | `lab.sh` | 2 |
| `job.json` | `lab.sh` | 1 |
| `history.json` | `lab.sh` | 4 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Add notifications on a job", https://docs.databricks.com/aws/en/jobs/notifications, read 23 December 2026
- Databricks, "Jobs system table reference", https://docs.databricks.com/aws/en/admin/system-tables/jobs, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
