# b2-hx-ch20-ex02 — The parameter name mismatch (independent break-fix)
## 1. Identity
b2-hx-ch20-ex02 · Book 2 Chapter 20 · Independent break-fix · Verification: Colab: a Glue-style job wrapper calling the unchanged Book 1 transformations with AWS configuration; platform lab on AWS Glue, pending real platform run.
## 2. Objective
A parameter name mismatch makes the job read the default path. Diagnose it from the supplied and read parameter names and the path actually read, fix the names and the default, and prove G0 and G2.
## 3. Brief
The partner has seen where the data would live and who could read it. Now it wants the weekly pack produced by its own AWS service, AWS Glue. "Fine," says Arun, "as long as the numbers are the same." Ravi adds: "The transformation stays the Book 1 code. Glue runs it, with parameters that say where to read and write." After a trial, one run produced an empty pack. The job had read a default path instead of the week's landing prefix.
## 4. Starter intent
Starter includes the faulty copy: ex02 job definition — A definition whose parameter name differs from the name the script reads. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix. Task: A parameter name mismatch makes the job read the default path. Diagnose it from the supplied and read parameter names and the path actually read, fix the names and the default, and prove G0 and G2.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch20-ex02, print the parameters the definition supplies and the parameters the script reads. Compare the names. If a name the script reads is not supplied, look for a default in the script, and print the path actually read. If it is the default path, and that path is empty or old, the mismatch is the cause. The fix aligns the names, and removes the silent default so that a missing required parameter stops the job.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (G0, G1, G2, G3, G4, G5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: G0 PASS; G1 PASS; G2 PASS; G3 PASS; G4 PASS; G5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Glue jobs and the Glue Data Catalog): a real lab on the author's registered accounts (AWS), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch20 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch20/catalog-mapping.csv` | 3 | 220 | `f57c4bfdd8342341caeb487fbc55c63a298538580ff38e88eb5875adc7a1614c` |
| `b2-ch20/ex02/glue-job-definition.json` | 11 | 344 | `67e2bbd522f3f7c02db3edb4b436381497e7d8f102aa02b605a30e32240f18c6` |
| `b2-ch20/glue-job-definition.json` | 11 | 316 | `b3d888cea9653d4cd2a04ca0eab0648fd25dde16286377a2609b36215484db72` |
| `b2-ch20/script-parameters.json` | 16 | 223 | `c9826a8959c1310ac519c19dbc75c46cb406225af8c44373fff8f95a7a1bb21f` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| normal: parameters the script reads that the job does not pass | `[]` |
| normal: arguments passed that the script does not read | `[]` |
| normal: resolved arguments | `{"--INPUT_PREFIX": "s3://healix-lake-prod/landing/", "--OUTPUT_PREFIX": "s3://healix-lake-prod/gold/", "--WEEK_START": "2026-03-30"}` |
| ex02: parameters the script reads that the job does not pass | `["--INPUT_PREFIX"]` |
| ex02: arguments passed that the script does not read | `["--INPUT_PATH"]` |
| ex02: resolved arguments | `{"--INPUT_PATH": "s3://healix-lake-prod/landing/", "--OUTPUT_PREFIX": "s3://healix-lake-prod/gold/", "--WEEK_START": "2026-03-30"}` |
| catalog mapping rows | `3` |
| catalog tables and locations | `[["healix_gold.quarantine", "s3://healix-lake-prod/gold/quarantine/"], ["healix_gold.weekly_pack", "s3://healix-lake-prod/gold/weekly_pack/"], ["healix_silver.appointments", "s3://healix-lake-prod/silver/appointments/"]]` |
| catalog locations all under the prod bucket | `true` |

Pending (not fixed values):

- output hashes of the Glue-written pack — written by Spark on Glue; recorded from the run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
