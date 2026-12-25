# b2-hx-ch25-ex02 — The committed service account key (independent break-fix)
## 1. Identity
b2-hx-ch25-ex02 · Book 2 Chapter 25 · Independent break-fix · Verification: Colab model: layout mapping and a service-account role model checked by the policy model, with a secret scan; platform lab on Google Cloud (Cloud Storage and IAM), pending real platform run.
## 2. Objective
A service account key is committed to the repository. Find it with the secret scan, describe the recovery, remove key-file use, and prove C4 and C5.
## 3. Brief
A third partner runs on Google Cloud. It asks where the data would live and who could read it. During review, Ravi finds a file in the partner's example repository that contains a service account key. "That key can act as the service account," he says. "It has to be treated as exposed."
## 4. Starter intent
Starter includes the repository files copy containing a committed (fake, teaching) service account key. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A service account key is committed to the repository. Find it with the secret scan, describe the recovery, remove key-file use, and prove C4 and C5.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch25-ex02, run the secret scan and list files with key-like content. Confirm that the content is a service account key. Check Git history for earlier commits containing it. The fix treats the key as exposed: disable or delete it, remove key-file use in favor of attached service accounts or impersonation, and record the incident. Removing the file alone is not enough.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (C0, C1, C2, C3, C4, C5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: C0 PASS; C1 PASS; C2 PASS; C3 PASS; C4 PASS; C5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Cloud Storage and service accounts on Google Cloud): a real lab on the author's registered accounts (Google Cloud), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch25 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch25/access-requests.json` | 24 | 622 | `2ebb3a07d6c6667dd11235f0dffe09c585b13e695abf7c01742e1a22e7eb1fda` |
| `b2-ch25/ex02/repo/sa-key.json` | 5 | 113 | `6cd2d3443f785973f01644a0e55ac2aace89cf87961d3d9b1609b5611c2a761a` |
| `b2-ch25/gcp-mapping.json` | 22 | 587 | `f3db06f4433e28336825d3158f87c6f97b4357bd4712db362b5d764cffa5c33d` |
| `b2-ch25/repo/job-config.json` | 4 | 71 | `44a14b1db120a819e49a8671bb3ffb1cfca188ca2946af624bf3a75d5275a641` |
| `b2-ch25/role-bindings.json` | 24 | 890 | `6c744918c9ea57073d3eddbc2b154b7f20d0d5483fbbdff941f2577d2bb0358b` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| zone URIs | `{"dev": {"bronze": "gs://healix-lake-dev/bronze/", "gold": "gs://healix-lake-dev/gold/", "landing": "gs://healix-lake-dev/landing/", "silver": "gs://healix-lake-dev/silver/"}, "prod": {"bronze": "gs://healix-lake-prod/bronze/", "gold": "gs://healix-lake-prod/gold/", "landing": "gs://healix-lake-prod/landing/", "silver": "gs://healix-lake-prod/silver/"}}` |
| dev and prod use different buckets | `true` |
| request read gs://healix-lake-prod/bronze/x.csv | `"ALLOW"` |
| request write gs://healix-lake-prod/gold/p.parquet | `"ALLOW"` |
| request write gs://healix-lake-prod/landing/x.csv | `"DENY"` |
| request delete gs://healix-lake-prod/bronze/x.csv | `"DENY"` |
| ex02 repository contains a service-account key file with a private key | `true` |
| normal repository job config contains no key | `false` |

Pending (not fixed values):

- actual Cloud Storage/IAM enforcement and error texts — recorded by the real platform run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
