# Lab b2-ch26: One job, a serverless batch and a small cluster

Book 2, Chapter 26. Platform: Google Cloud. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Google Cloud CLI signed in (`gcloud auth list` shows your account), a practice project in `B2_GCP_PROJECT`, `jq` and `python3`.
- The Dataproc API and the Compute Engine API enabled in the project, and permission to grant one project role.
- A default VPC subnet in the region with Private Google Access switched on, which serverless batches need.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read the two submit commands in `lab.sh`. The file and the job arguments are the same; what differs is who provides the machines.
2. Run `bash up.sh`. It creates the bucket, the inputs, and one service account that both kinds of run use.
3. Run `bash lab.sh`. It submits the batch, then creates a cluster of one node, submits the job there, and deletes the cluster at once.
4. In the console, open the Spark service's **Batches** page and read the batch's runtime version and duration. Then open **Jobs** and read the same facts of the cluster job.
5. Write down four times: batch submitted, batch finished, cluster requested, cluster job finished.

## What to expect

- The pack `pack-1530d1fc922d` from both runs, both on Spark 3.5.
- The batch has no machine for you to size, stop or forget. The cluster has a machine type, an image version and an idle limit that you chose.
- The cluster is gone before `verify.sh` starts. The idle limit is only the second line of defense.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `batch.json` | `lab.sh` | 2 |
| `cluster.json` | `lab.sh` | 3 |
| `cluster-job.json` | `lab.sh` | 1 |
| `serverless-pack.json` | `lab.sh` | 12 |
| `cluster-pack.json` | `lab.sh` | 12 |

## Official documentation

- Google Cloud CLI, "gcloud storage", https://docs.cloud.google.com/sdk/gcloud/reference/storage, read 23 December 2026
- Google Cloud CLI, "gcloud dataproc", https://docs.cloud.google.com/sdk/gcloud/reference/dataproc, read 23 December 2026
- Google Cloud, "Serverless for Apache Spark runtime versions", https://docs.cloud.google.com/dataproc-serverless/docs/concepts/versions/dataproc-serverless-versions, read 23 December 2026
- Google Cloud, "Dataproc image version list", https://docs.cloud.google.com/dataproc/docs/concepts/versioning/dataproc-version-clusters, read 23 December 2026

## Notes

- Product name: Google's documentation now uses the name Managed Service for Apache Spark, while the command group is still `gcloud dataproc`.
- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
