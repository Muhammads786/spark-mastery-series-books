# Lab b2-ch19: Zone prefixes, one job role, and two refused actions

Book 2, Chapter 19. Platform: AWS. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- AWS CLI version 2 signed in to a practice account (`aws sts get-caller-identity` answers), `jq` and `python3`.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `job-role-policy.json` beside the policy in Section 19.3. The three statements are the same; only the bucket name differs.
2. Read `job-role-trust.json`. It lets you, and nobody else, take on the role for this lab. A real job's trust policy names a service such as `glue.amazonaws.com` in that place.
3. Run `bash up.sh`. It creates the bucket with public access blocked, the four prefixes, the inputs, and the role.
4. Run `bash lab.sh`. It takes on the role for a short session, reads one object from `bronze/`, writes one to `silver/`, and then tries two actions that the policy does not allow.
5. In the S3 console, open the bucket and check that `bronze/facilities.csv` still exists. In the IAM console, open the role and read its **Permissions** and **Trust relationships** tabs.

## What to expect

- The read and the write succeed; the delete and the write to `landing/` fail with `AccessDenied`.
- No statement says `Deny`. Both actions are refused because nothing allows them.
- The temporary credentials are removed from `.state` when the lab ends, and they expire by themselves.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `job-role-policy.json` | IAM document |
| `job-role-trust.json` | IAM document |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `landing.json` | `lab.sh` | 2 |
| `policy.json` | `lab.sh` | 5 |
| `allowed.json` | `lab.sh` | 2 |
| `identity.json` | `lab.sh` | 1 |
| `denied-delete.json` | `lab.sh` | 3 |
| `denied-write.json` | `lab.sh` | 3 |
| `bronze-after.json` | `lab.sh` | 1 |

## Official documentation

- AWS CLI, "s3api" and "s3", https://docs.aws.amazon.com/cli/latest/reference/s3api/, read 23 December 2026
- AWS CLI, "iam", https://docs.aws.amazon.com/cli/latest/reference/iam/, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
