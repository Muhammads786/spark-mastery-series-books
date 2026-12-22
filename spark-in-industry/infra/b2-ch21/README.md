# Lab b2-ch21: The unchanged job on a transient EMR cluster

Book 2, Chapter 21. Platform: AWS. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- AWS CLI version 2 signed in to a practice account, `jq` and `python3`.
- The account-level roles `EMR_DefaultRole` and `EMR_EC2_DefaultRole`. Create them once with `aws emr create-default-roles`; they are shared by the account, so `down.sh` leaves them.
- A default VPC in the region, because the lab names no subnet.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `steps.json`. It is the `spark-submit` command of Section 21.3 as a list of arguments, with one bucket for input, output and evidence.
2. Run `bash up.sh`. It creates only the bucket and uploads the inputs and the job. No compute is running yet.
3. Run `bash lab.sh`. It creates a cluster of one node, which runs the step and ends. The script waits, which takes longer than the job itself because the machine must start first.
4. While it waits, open the EMR console, choose the cluster, and watch its state change from **Starting** to **Running** to **Terminating**.
5. Open the step's log files under `logs/` in the bucket and find the line that starts with `PUBLISHED`.

## What to expect

- The pack `pack-1530d1fc922d`, from Spark 3.5 this time. The same rules give the same bytes on Spark 3.5 and on Spark 4.1.
- The cluster ends with the reason `ALL_STEPS_COMPLETED`. You did not have to remember to stop it.
- Two more limits protect you: an idle timeout of 15 minutes, and `down.sh`, which stops any lab cluster that is still active.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_job.py` | the weekly pack job, with the rules of Book 1, Chapter 34 |
| `steps.json` | the Spark step of the cluster |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `cluster.json` | `lab.sh` | 3 |
| `steps.json` | `lab.sh` | 2 |
| `pack.json` | `lab.sh` | 12 |

## Official documentation

- AWS CLI, "emr", https://docs.aws.amazon.com/cli/latest/reference/emr/, read 23 December 2026
- Amazon EMR, "Amazon EMR release 7.14.0", https://docs.aws.amazon.com/emr/latest/ReleaseGuide/emr-7140-release.html, read 23 December 2026
- Amazon EMR, "Configuring a cluster to continue or terminate after step execution", https://docs.aws.amazon.com/emr/latest/ManagementGuide/emr-plan-longrunning-transient.html, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
