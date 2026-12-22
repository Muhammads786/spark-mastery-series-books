# Lab b2-ch20: A Glue 6.0 job around the unchanged code

Book 2, Chapter 20. Platform: AWS. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- AWS CLI version 2 signed in to a practice account (`aws sts get-caller-identity` answers), `jq` and `python3`.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `glue_wrapper.py`. It is the only file that imports `awsglue`; it turns `--WEEK_START`, `--INPUT_PREFIX` and `--OUTPUT_PREFIX` into the arguments of `healix_job.py`.
2. Read `glue-role-policy.json` statement by statement. It names one bucket, one database and one group of logs. The broad managed policy `AWSGlueServiceRole` is not attached.
3. Run `bash up.sh`, then `bash lab.sh`. The run takes some minutes because Glue starts workers first.
4. In the Glue console, open the job's **Runs** tab and read the Glue version, the worker type and the duration.
5. Open **Data Catalog** > **Tables**, choose `weekly_pack`, and find its location in S3 and its columns.

## What to expect

- The pack `pack-1530d1fc922d`, written by Spark 4.1 on Python 3.13, the versions of Glue 6.0.
- Two tables in the database `b2_ch20_healix`. The catalog stores their names, columns and locations; the rows stay in S3.
- A role without a managed policy is enough. If Glue refuses an action, the message names it, and you decide whether the job really needs it.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `glue_wrapper.py` | turns AWS Glue job parameters into the arguments of the unchanged healix_job.py |
| `glue-role-trust.json` | IAM document |
| `glue-role-policy.json` | IAM document |
| `glue-job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `pack.json` | `lab.sh` | 13 |
| `tables.json` | `lab.sh` | 1 |
| `role.json` | `lab.sh` | 1 |

## Official documentation

- AWS CLI, "glue", https://docs.aws.amazon.com/cli/latest/reference/glue/, read 23 December 2026
- AWS Glue, "AWS Glue versions", https://docs.aws.amazon.com/glue/latest/dg/release-notes.html, read 23 December 2026
- AWS Glue, "Using job parameters in AWS Glue jobs", https://docs.aws.amazon.com/glue/latest/dg/aws-glue-programming-etl-glue-arguments.html, read 23 December 2026
- AWS Glue, "Setting up IAM permissions for AWS Glue", https://docs.aws.amazon.com/glue/latest/dg/set-up-iam.html, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
