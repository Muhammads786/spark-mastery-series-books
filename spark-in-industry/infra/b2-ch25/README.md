# Lab b2-ch25: Managed folders, one service account, two refused actions

Book 2, Chapter 25. Platform: Google Cloud. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Google Cloud CLI signed in (`gcloud auth list` shows your account), a practice project in `B2_GCP_PROJECT`, `jq` and `python3`.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read the bindings in Section 25.3 and find the three `bind` lines in `up.sh`. Each one names a folder and a role.
2. Run `bash up.sh`. It creates a bucket with uniform access and no public access, four managed folders, the inputs, and the service account `b2-ch25-job-sa`.
3. In the console, open **Cloud Storage** > the bucket, and open the menu of the folder `silver/`. Read who has access to it.
4. Run `bash lab.sh`. It acts as the service account: it reads from `bronze/`, writes to `silver/`, tries to write to `landing/`, and tries to delete from `bronze/`.
5. Read the two refusals in `.state/evidence`. Each message names the permission that is missing.

## What to expect

- Two actions work and two are refused with HTTP status 403.
- `roles.json` has an empty list for `landing`. The service account has no access there at all, and that is by design.
- No key file was created. Impersonation gives a short-lived token, so nothing has to be stored or deleted.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |

| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `landing.json` | `lab.sh` | 2 |
| `roles.json` | `lab.sh` | 4 |
| `allowed.json` | `lab.sh` | 2 |
| `denied-write.json` | `lab.sh` | 3 |
| `denied-delete.json` | `lab.sh` | 3 |
| `bronze-after.json` | `lab.sh` | 1 |

## Official documentation

- Google Cloud CLI, "gcloud storage", https://docs.cloud.google.com/sdk/gcloud/reference/storage, read 23 December 2026
- Google Cloud, "Managed folders", https://docs.cloud.google.com/storage/docs/managed-folders, read 23 December 2026
- Google Cloud, "IAM roles for Cloud Storage", https://docs.cloud.google.com/storage/docs/access-control/iam-roles, read 23 December 2026
- Google Cloud, "Service account impersonation", https://docs.cloud.google.com/iam/docs/service-account-impersonation, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
