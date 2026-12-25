# Lab b2-ch28: The run that was green and empty

Book 2, Chapter 28. Platform: Databricks. Draft v0.12, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `job.json`. The parameter `input` names the folder `landing/2026-03-30`, and the parameter `min_rows` is 0, which switches the guard off.
2. Run `bash up.sh`, then `bash lab.sh`. Three runs follow: the incident, the recovery, and a test of the prevention.
3. Open the first run in **Jobs & Pipelines** and look only at its color. Then read its output, and find the line that tells the truth.
4. Compare `incident-landing.json` with the folder `landing/2026-03-30-late` in **Catalog**. This is the evidence for the cause.
5. Open the third run and read why it failed. The guard refused to publish.
6. Fill in `.state/evidence/post-incident-report.json`. Answer each of the seven questions in one or two sentences, and name at least one evidence file in the answer about the recovery.

## What to expect

- A green run with 0 input lines. The clinic table has four rows of zeros and the summary has 140 rows of zeros, so even "the file exists" and "the file has rows" are true.
- The recovery run publishes `pack-1530d1fc922d` with the same code.
- The guarded run is red. A red run on empty input is the improvement: it calls somebody.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `post-incident-report-form.json` | the seven questions of the post-incident report, empty; `lab.sh` copies it once |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `incident-run.json` | `lab.sh` | 2 |
| `incident-pack.json` | `lab.sh` | 4 |
| `incident-landing.json` | `lab.sh` | 1 |
| `recovery-pack.json` | `lab.sh` | 11 |
| `guarded-run.json` | `lab.sh` | 2 |
| `history.json` | `lab.sh` | 1 |
| `post-incident-report.json` | you, by hand | 7 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
