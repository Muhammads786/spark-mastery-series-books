# Lab b2-ch01: The four zones in a Unity Catalog volume

Book 2, Chapter 1. Platform: Databricks. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Databricks CLI signed in to the workspace (`databricks current-user me` answers), `jq` and `python3` on the computer that runs the scripts.
- Permission to create a catalog, and jobs on serverless compute, in that workspace.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Open `infra/b2-ch01/up.sh` and find the line that creates the volume and the line that creates the four folders.
2. Run `bash up.sh`. It creates the catalog `b2_ch01_lab`, the schema `lake`, the managed volume `files`, and the folders `landing`, `bronze`, `silver` and `gold`; then it copies the nine practice-week files into `landing/`.
3. In the workspace, open **Catalog**, then `b2_ch01_lab` > `lake` > `files`, and look at the four folders. Open `landing` and count the files.
4. Run `bash lab.sh`. It downloads the nine files from the volume again and hashes the downloaded copies.
5. Open `.state/evidence/landing-hashes.json` and compare one line by eye with the table in Section 1.3.

## What to expect

- Four folders and no others at the top of the volume.
- Nine files in `landing/`, 32,578 bytes in total, each with the SHA-256 value that Section 1.3 prints.
- `bronze/`, `silver/` and `gold/` are empty: nothing has been processed yet.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |

| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `zones.json` | `lab.sh` | 1 |
| `landing-hashes.json` | `lab.sh` | 10 |

## Official documentation

- Databricks CLI, "catalogs", "schemas", "volumes", "fs" and "workspace" command groups, https://docs.databricks.com/aws/en/dev-tools/cli/reference/, read 23 December 2026
- Databricks CLI, "jobs" command group, https://docs.databricks.com/aws/en/dev-tools/cli/reference/jobs-commands, read 23 December 2026
- Databricks, "Serverless environment versions", https://docs.databricks.com/aws/en/release-notes/serverless/environment-version/, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
