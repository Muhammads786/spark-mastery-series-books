# Lab b2-ch29: Four incidents, F1 to F4, on the platform

Book 2, Chapter 29. Platform: Databricks. Draft v0.12, 23 December 2026. **Not run:** the scripts passed static checks only.

> **This lab contains the worked solution.** The scripts create each failure, recover it and test the control, so their names, comments and rules reveal the causes. Investigate the incidents in the Colab exercises first, and open this folder afterwards.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create three catalogs, and jobs on serverless compute, in that workspace.
- An account-level CLI profile in `B2_ACCOUNT_PROFILE` and the account ID in `B2_DATABRICKS_ACCOUNT_ID`: `up.sh` gives you the Service Principal User role on the lab's own service principal, which a job's `run_as` setting needs.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Finish your own diagnosis of F1 to F4 with exercises 1 and 2, and write down the cause that your evidence supports.
2. Read `job.json` and `required-access.json`. The job has an extract stage and a publish stage, and it runs as a service principal.
3. Run `bash up.sh`, then `bash lab.sh`. Every incident goes through the same phases: baseline, injection, recovery and negative test.
4. For F3, open the failed run in **Jobs & Pipelines**. Copy the error, find the object and the action in it, and then open the repaired run and check that `extract` was not started again.
5. For F4, open `b2_ch29_dev` > `gold` > `files` in **Catalog** and look for the pack that the prod job left there. Do this before you run `down.sh`, with the evidence files `f4-dev-contaminated.json` and `f4-dev-clean.json` beside it.
6. Run `bash verify.sh`. Then complete one post-incident report for each incident, with the seven questions of Section 28.9.

## What to expect

- F1: the load stops at the second part and leaves 17 rows. The recovery ends with 34 rows and the reference SHA-256 of the extract.
- F2: the faulty run is green. The recovered table has eight rows, and a replay of the same batch changes nothing.
- F3: `extract` succeeds and `publish` fails. One privilege returns, and the repair starts only the failed task.
- F4: a green run leaves prod without its pack. The replay publishes `pack-1530d1fc922d` to prod, and dev keeps only the file of its own team.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `incident_tables.py` | F1 and F2: baseline, injection, recovery and negative test in Delta tables |
| `tables-job.json` | job definition for F1 and F2; it runs as you |
| `healix_job.py` | F3 and F4: the weekly pack in two stages, with the rules of Book 1, Chapter 34 |
| `job.json` | job definition for F3 and F4; `up.sh` fills the names between double underscores |
| `required-access.json` | the privileges that the job needs, and those that it must not hold |
| `check_access.py` | compares `required-access.json` with the effective grants |
| `access-change-request.json` | the change that restores one privilege |
| `dev-own-pack.json` | a file of the dev team, which the cleanup must not touch |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `f1-baseline.json` | `lab.sh` | 2 |
| `f1-inject.json` | `lab.sh` | 3 |
| `f1-inject-run.json` | `lab.sh` | 2 |
| `f1-recover.json` | `lab.sh` | 9 |
| `f1-negative.json` | `lab.sh` | 2 |
| `f1-negative-error.json` | `lab.sh` | 1 |
| `f2-baseline.json` | `lab.sh` | 2 |
| `f2-inject.json` | `lab.sh` | 2 |
| `f2-inject-run.json` | `lab.sh` | 2 |
| `f2-recover.json` | `lab.sh` | 5 |
| `f2-negative.json` | `lab.sh` | 1 |
| `f2-negative-error.json` | `lab.sh` | 1 |
| `f3-access-baseline.json` | `lab.sh` | 1 |
| `f3-packs-baseline.json` | `lab.sh` | 1 |
| `f3-access-broken.json` | `lab.sh` | 3 |
| `f3-stages.json` | `lab.sh` | 2 |
| `f3-error.json` | `lab.sh` | 1 |
| `f3-packs-broken.json` | `lab.sh` | 1 |
| `f3-change.json` | `lab.sh` | 2 |
| `f3-access-restored.json` | `lab.sh` | 3 |
| `f3-repaired-run.json` | `lab.sh` | 2 |
| `f3-resume.json` | `lab.sh` | 3 |
| `f3-pack.json` | `lab.sh` | 11 |
| `f3-packs-recovered.json` | `lab.sh` | 1 |
| `f4-baseline-run.json` | `lab.sh` | 2 |
| `f4-incident-run.json` | `lab.sh` | 2 |
| `f4-prod-stale.json` | `lab.sh` | 1 |
| `f4-dev-contaminated.json` | `lab.sh` | 1 |
| `f4-preserved-manifest.json` | `lab.sh` | 2 |
| `f4-pack.json` | `lab.sh` | 11 |
| `f4-prod-recovered.json` | `lab.sh` | 1 |
| `f4-dev-clean.json` | `lab.sh` | 1 |
| `f4-negative-error.json` | `lab.sh` | 1 |
| `f4-dev-after-negative.json` | `lab.sh` | 1 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group (run-now, update, repair-run), https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Roles for managing service principals", https://docs.databricks.com/aws/en/security/auth/access-control/service-principal-acl, read 23 December 2026
- Databricks CLI, "account access-control" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/account-access-control-commands, read 23 December 2026
- Databricks CLI, "grants" command group (update, get-effective), https://docs.databricks.com/aws/en/dev-tools/cli/reference/grants-commands, read 23 December 2026
- Databricks, "Upsert into a Delta Lake table using merge", https://docs.databricks.com/aws/en/delta/merge, read 23 December 2026

## Notes

- `lab.sh` takes an optional list of incidents, for example `bash lab.sh F3`. The full `verify.sh` passes only when all incidents have run. To repeat an incident from a clean state, run `down.sh` and `up.sh` first.
- The exercises simulate grants and deployments with files. This lab uses real grants, a real service principal and real runs. Only evidence from this lab may be called platform evidence.
- F4 repeats the wrong catalog value with a job parameter. In the story the value comes from an environment variable of the deployment runner. The effect on the job is the same, and the source of the value is not tested here.
- `access-change-request.json` stands for an approval. A real team approves the change in its review system.
- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
