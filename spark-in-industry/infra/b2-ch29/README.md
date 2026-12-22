# Lab b2-ch29: A removed permission and a mixed-up target

Book 2, Chapter 29. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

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

1. Read `job.json`. The job runs as a service principal, its target is always `prod`, and the catalog is a parameter. This is the mistake waiting to happen in F4.
2. Run `bash up.sh`, then `bash lab.sh`. The script starts four runs: F3 broken, F3 repaired, F4 broken, F4 repaired.
3. Open the first failed run. Copy the error message, and find in it the object and the kind of access.
4. In **Catalog**, open `b2_ch29_prod` > `bronze` > **Permissions** and check that the grant is back. Then open the audit records or the script's output and note when it was removed and when it returned.
5. Open the second failed run. Notice that it stopped before it read a file, and check that `b2_ch29_dev` > `gold` is still empty.
6. Write one incident record for each failure with the template of Section 28.9.

## What to expect

- F3: same code, same input, same schedule; one grant is missing. The message names the permission, so the first place to look is the grant history and not the code.
- F4: the run is refused by the job itself, with a message in plain words. Without that check, it would have looked for the inputs in the wrong catalog.
- Both repaired runs publish `pack-1530d1fc922d`, which is the proof of recovery.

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
| `f3-failed.json` | `lab.sh` | 2 |
| `f3-error.json` | `lab.sh` | 1 |
| `f3-pack.json` | `lab.sh` | 11 |
| `f4-failed.json` | `lab.sh` | 2 |
| `f4-error.json` | `lab.sh` | 1 |
| `f4-dev-untouched.json` | `lab.sh` | 1 |
| `f4-pack.json` | `lab.sh` | 11 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Roles for managing service principals", https://docs.databricks.com/aws/en/security/auth/access-control/service-principal-acl, read 23 December 2026
- Databricks CLI, "account access-control" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/account-access-control-commands, read 23 December 2026
- Databricks CLI, "grants" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/grants-commands, read 23 December 2026

## Notes

- F1 and F2 are data incidents. They are reproduced in Colab in Section 29.5 and need no platform.
- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
