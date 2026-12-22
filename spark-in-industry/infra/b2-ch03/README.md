# Lab b2-ch03: Libraries from a volume, and the outbound path

Book 2, Chapter 3. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.
- `pip` on your computer: `up.sh` builds the small wheel in `healix_rules/`, and `pip` fetches `setuptools` if it is not in its cache.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Read `healix_rules/healix_rules.py`. It is a library of one function, small enough to check by hand.
2. Run `bash up.sh`. It builds the wheel on your computer, copies it into the volume `b2_ch03_lab.libs.files`, and creates a job whose environment installs the wheel from that volume path.
3. In the job's page, open the task's **Environment** and find the volume path under the dependencies. No package index is named.
4. Run `bash lab.sh`. The job imports the library, computes one known rate, and tries one request to the Python package index.
5. If you administer the Databricks account, open the account console and find the network policy that applies to serverless compute in this workspace. The lab reads this page and changes nothing on it.

## What to expect

- `library_version` is `1.0.0` and `dna_rate_check` is 17.6, the Blacktown rate from Book 1.
- `outbound.result` is `reached` on a workspace with open egress and `not reached` on one with a restrictive policy. Write down which one you saw and which setting explains it.
- The import works in both cases, because the wheel came from the volume.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |
| `healix_rules/pyproject.toml` | build settings of the wheel |
| `healix_rules/healix_rules.py` | tests that run without Spark |
| `library_check.py` | imports a library that was installed from a volume and tries one outbound request |
| `job.json` | job definition; `up.sh` fills the names between double underscores |
| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `run.json` | `lab.sh` | 2 |
| `library.json` | `lab.sh` | 4 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026
- Databricks, "Serverless egress control", https://docs.databricks.com/aws/en/security/network/serverless-network-security/network-policies, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
