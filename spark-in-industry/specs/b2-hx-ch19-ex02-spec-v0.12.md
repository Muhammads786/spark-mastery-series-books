# b2-hx-ch19-ex02 — The policy that allowed a wider prefix (independent break-fix)
## 1. Identity
b2-hx-ch19-ex02 · Book 2 Chapter 19 · Independent break-fix · Verification: Colab model: the layout mapping in configuration and an IAM-style policy checked by the Chapter 2 policy model; platform lab on AWS (S3 and IAM), pending real platform run.
## 2. Objective
A policy allows a wider prefix than intended. Diagnose it from the statements, the prefixes they match and the decision log, narrow the pattern, and prove A2, A3 and A5.
## 3. Brief
A partner organization runs on AWS. It asks Healix to show two things before any data is shared: where the weekly pack's data would live in AWS storage, and who could read it. Ravi translates the request: "Same layout, same rules. Landing stays untouched, each stage writes to its own zone, and the job runs as a role with only the access it needs. Show them the mapping and the policy, and show that something is refused." The partner adds one condition: "No access keys in code or configuration."
## 4. Starter intent
Starter includes the faulty copy: ex02 policy copy — A policy whose resource pattern allows a wider prefix than intended. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A policy allows a wider prefix than intended. Diagnose it from the statements, the prefixes they match and the decision log, narrow the pattern, and prove A2, A3 and A5.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch19-ex02, list each policy statement with its resource pattern. For each pattern, list the prefixes it matches among the known prefixes, including any prefix whose name begins with another. If a statement matches a prefix it was not meant to, such as silver-archive when it meant silver/, the pattern is too wide. Check the decision log for requests on that prefix that were allowed. The fix narrows the pattern, usually by including the slash after the prefix, and A5 checks scope in future.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (A0, A1, A2, A3, A4, A5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: A0 PASS; A1 PASS; A2 PASS; A3 PASS; A4 PASS; A5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (S3 buckets and IAM roles on AWS): a real lab on the author's registered accounts (AWS), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch19 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch19/access-requests.json` | 34 | 1028 | `52036b313a6a50c79d3321e94cf360ea9b3dd7f1498ea350d04ef750062d53ca` |
| `b2-ch19/aws-mapping.json` | 22 | 587 | `f72e8e912c1b51a2007bf82d3117d582214b2f6974cc868c0ee7ffba132947dc` |
| `b2-ch19/ex02/job-role-policy.json` | 38 | 730 | `c03fbc962cfe53c68a1c2e4952c83cf0dd370510f44ec7a93ca4f4a91cd35790` |
| `b2-ch19/job-role-policy.json` | 38 | 731 | `ffef3d31977984393defcb4d68c2b6eeab490a064db7fa15269949634d2bb7cb` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| zone URIs | `{"dev": {"bronze": "s3://healix-lake-dev/bronze/", "gold": "s3://healix-lake-dev/gold/", "landing": "s3://healix-lake-dev/landing/", "silver": "s3://healix-lake-dev/silver/"}, "prod": {"bronze": "s3://healix-lake-prod/bronze/", "gold": "s3://healix-lake-prod/gold/", "landing": "s3://healix-lake-prod/landing/", "silver": "s3://healix-lake-prod/silver/"}}` |
| dev and prod use different buckets | `true` |
| normal policy: s3:GetObject healix-lake-prod/bronze/appointments/x.csv | `"ALLOW"` |
| normal policy: s3:PutObject healix-lake-prod/silver/appointments/p.parquet | `"ALLOW"` |
| normal policy: s3:PutObject healix-lake-prod/gold/weekly_pack/p.parquet | `"ALLOW"` |
| normal policy: s3:DeleteObject healix-lake-prod/landing/appointments/x.csv | `"DENY"` |
| normal policy: s3:PutObject healix-lake-prod/landing/appointments/x.csv | `"DENY"` |
| normal policy: s3:GetObject healix-lake-prod/silver-archive/p.parquet | `"DENY"` |
| ex02 policy: s3:GetObject healix-lake-prod/bronze/appointments/x.csv | `"ALLOW"` |
| ex02 policy: s3:PutObject healix-lake-prod/silver/appointments/p.parquet | `"ALLOW"` |
| ex02 policy: s3:PutObject healix-lake-prod/gold/weekly_pack/p.parquet | `"ALLOW"` |
| ex02 policy: s3:DeleteObject healix-lake-prod/landing/appointments/x.csv | `"DENY"` |
| ex02 policy: s3:PutObject healix-lake-prod/landing/appointments/x.csv | `"DENY"` |
| ex02 policy: s3:GetObject healix-lake-prod/silver-archive/p.parquet | `"ALLOW"` |

Pending (not fixed values):

- actual S3/IAM enforcement and error texts on AWS — recorded by the real platform run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
