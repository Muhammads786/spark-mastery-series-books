# Lab b2-ch27: Reconciliation in BigQuery, by key and not by total

Book 2, Chapter 27. Platform: Google Cloud. Draft v0.11, 23 December 2026. **Not run:** the scripts passed static checks only.

## Before you start

- Google Cloud CLI signed in (`gcloud auth list` shows your account), a practice project in `B2_GCP_PROJECT`, `jq` and `python3`.
- The BigQuery API enabled. The `bq` command comes with the Google Cloud CLI.

## Order

1. `bash up.sh` creates the resources. It stops if resources of this lab already exist, or if it cannot list them.
2. `bash lab.sh` carries out the lab steps and saves the evidence.
3. `bash verify.sh` compares the evidence with `expected-evidence.json`. It changes nothing.
4. `bash down.sh` removes the resources and lists again. Run it also when an earlier step failed.

## Steps

1. Look at the two CSV files in `fixtures/b2-ch27`. Two clinics have each other's number in the warehouse copy.
2. Run `bash up.sh`. It creates a bucket and a dataset, loads both files into tables, and defines `pack_external` over the file in the bucket.
3. Run `bash lab.sh`. It runs the comparison of totals, the comparison by key, and a query on the external table.
4. In the BigQuery console, open `b2_ch27_lab`, choose `pack_external` > **Details**, and find the source URI. Do the same for `pack` and notice that it has a storage size instead.
5. Paste the comparison by key into the query editor. Before you run it, read how many bytes it will process.

## What to expect

- Totals: 4 rows and 110 attended on both sides. The totals pass, and the data is wrong.
- By key: `HX-BLK` 30 against 25, and `HX-BNE` 25 against 30.
- The external table gives the same four rows as `pack`, without a copy of the data in BigQuery storage.

## Files

| File | Purpose |
|---|---|
| `up.sh`, `lab.sh`, `verify.sh`, `down.sh` | the four lab scripts; they share `../lib/b2lab.sh` |

| `expected-evidence.json` | the rules that `verify.sh` applies to each evidence file |

## Evidence

All evidence is in `.state/evidence/`. `down.sh` moves `.state` to `.archive/<time>` after a proven teardown, and keeps it in place otherwise.

| Evidence file | Saved by | Rules |
|---|---|---|
| `totals.json` | `lab.sh` | 2 |
| `mismatches.json` | `lab.sh` | 3 |
| `external.json` | `lab.sh` | 4 |
| `external-table.json` | `lab.sh` | 2 |

## Official documentation

- Google Cloud CLI, "gcloud storage", https://docs.cloud.google.com/sdk/gcloud/reference/storage, read 23 December 2026
- Google Cloud, "bq command-line tool reference", https://docs.cloud.google.com/bigquery/docs/reference/bq-cli-reference, read 23 December 2026
- Google Cloud, "External tables", https://docs.cloud.google.com/bigquery/docs/external-data-cloud-storage, read 23 December 2026

## Notes

- Command syntax follows the pages above. The first real run confirms it and records the screenshots, the times and the cost.
