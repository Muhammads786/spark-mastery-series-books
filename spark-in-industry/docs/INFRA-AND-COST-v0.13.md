# Book 2 draft v0.12: lab scripts and cost estimates (Chapters 1–30)

23 December 2026 (Australia/Sydney). **No script has been run, no cloud has been called, and nothing here is a verified result.** Every lab stays pending real platform run. In v0.12 the labs b2-ch28, b2-ch29 and b2-ch30 are new or changed for incidents F1–F10. The other 27 labs and `infra/lib/` are byte-identical to v0.11, and their files still name v0.11: the version in a file is the version that last changed it.

## 1. Contents

265 files: 122 shell scripts, 37 Python files, 64 JSON files, 1 notebook, 3 YAML files, 3 TOML files and 1 Terraform file, with one README for each lab.

Every lab has `up.sh`, `lab.sh`, `verify.sh`, `down.sh`, `README.md` and `expected-evidence.json`. Shared code is in `infra/lib/`: `b2lab.sh` (sign-in checks, listings, teardown verdict) and `check_evidence.py` (comparison of evidence with expected values).

## 2. Rules in the shared code

- A listing that fails, or that returns something other than JSON, is an error. It is never read as an empty list.
- The teardown gives one of three verdicts: TEARDOWN PASSED, TEARDOWN FAILED (something is left) or TEARDOWN NOT PROVEN (a listing could not be read). Only PASSED returns exit code 0.
- `verify.sh` compares the content of each evidence file with `expected-evidence.json`. A file that only exists does not pass.
- Evidence is written to `.state/evidence/` and moved to `.archive/` after a passed teardown.

## 3. Labs

| Ch | Lab | Platform | Evidence the learner saves by hand |
|---|---|---|---|
| 1 | The four zones in a Unity Catalog volume | Databricks | none; `lab.sh` saves everything |
| 2 | A job that runs as a service principal | Databricks | none; `lab.sh` saves everything |
| 3 | Libraries from a volume, and the outbound path | Databricks | none; `lab.sh` saves everything |
| 4 | A pinned runtime and a wheel on classic compute | Databricks | none; `lab.sh` saves everything |
| 5 | Governed tables, their details and their history | Databricks | none; `lab.sh` saves everything |
| 6 | A three-task job with a schedule and retries | Databricks | none; `lab.sh` saves everything |
| 7 | A budget alert, tags, and a proven cleanup | Databricks | none; `lab.sh` saves everything |
| 8 | First run in the workspace, compared by SHA-256 | Databricks | none; `lab.sh` saves everything |
| 9 | OPTIMIZE, VACUUM and time travel on a Delta table | Databricks | none; `lab.sh` saves everything |
| 10 | Dev and prod catalogs with least privilege | Databricks | none; `lab.sh` saves everything |
| 11 | Row filter, column mask and the audit trail | Databricks | none; `lab.sh` saves everything |
| 12 | Three nights of changes applied with MERGE | Databricks | none; `lab.sh` saves everything |
| 13 | A multi-task job with parameters | Databricks | none; `lab.sh` saves everything |
| 14 | One bundle, two targets | Databricks | none; `lab.sh` saves everything |
| 15 | A pull request, a gate and a deployment | Databricks | none; `lab.sh` saves everything |
| 16 | Catalogs, tables and grants from Terraform | Databricks | none; `lab.sh` saves everything |
| 17 | An events stream that stops and restarts | Databricks | none; `lab.sh` saves everything |
| 18 | A failed run, its notification and the alert record | Databricks | none; `lab.sh` saves everything |
| 19 | Zone prefixes, one job role, and two refused actions | AWS | none; `lab.sh` saves everything |
| 20 | A Glue 6.0 job around the unchanged code | AWS | none; `lab.sh` saves everything |
| 21 | The unchanged job on a transient EMR cluster | AWS | none; `lab.sh` saves everything |
| 22 | One role for reading, folder permissions for writing | Azure | none; `lab.sh` saves everything |
| 23 | The same job on Synapse Spark and Fabric Spark | Azure | `fabric-pack.json`, saved by the learner from the Fabric notebook |
| 24 | A recommendation from the two runs of Chapter 23 | Azure | `report.json`, filled in by the learner |
| 25 | Managed folders, one service account, two refused actions | Google Cloud | none; `lab.sh` saves everything |
| 26 | One job, a serverless batch and a small cluster | Google Cloud | none; `lab.sh` saves everything |
| 27 | Reconciliation in BigQuery, by key and not by total | Google Cloud | none; `lab.sh` saves everything |
| 28 | The run that was green and empty | Databricks | `post-incident-report.json`, seven answers, filled in by the learner |
| 29 | Four incidents, F1 to F4 | Databricks | none; `lab.sh` saves everything |
| 30 | Six incidents, F5 to F10 | Databricks | none; `lab.sh` saves everything |

Chapter 24 creates no cloud resource. It reads the archived evidence of Chapter 23.

### Incident labs in v0.12

| Lab | Incidents | Phases of each incident | Checks in `verify.sh` |
|---|---|---|---|
| b2-ch28 | The example incident of Chapter 28 | incident, recovery, test of the guard, report | 7 |
| b2-ch29 | F1, F2, F3, F4 | baseline, injection, recovery, negative test | 34 |
| b2-ch30 | F5, F6, F7, F8, F9, F10 | baseline, injection, recovery, negative test | 36 |

- The three labs create only their own catalogs, jobs and one service principal, and `down.sh` removes them.
- F3 removes one grant from the lab's own service principal and gives it back. F4 writes to a second catalog of the lab, never to an existing one.
- F7 starts two real runs of one job. The slow one waits for 420 seconds on purpose.
- F10 generates 1,000,000 rows from the fixture counts at run time. Its times are recorded and have no expected value.
- The usage of these labs is higher than in v0.11, because they start more runs. The cost stays pending until the first real run.

## 4. Versions

| Service | Version in the labs | Source, read 23 December 2026 |
|---|---|---|
| Databricks serverless jobs | environment version 5 (Python 3.12) | Databricks serverless environment versions |
| Databricks classic compute (Chapter 4) | Databricks Runtime 18 LTS (Spark 4.1.0) | https://docs.databricks.com/aws/en/release-notes/runtime/18 |
| AWS Glue | 6.0 (Spark 4.1.1, Python 3.13) | https://docs.aws.amazon.com/glue/latest/dg/release-notes.html |
| Amazon EMR | emr-7.14.0 (Spark 3.5.8) | Amazon EMR release guide |
| Azure Synapse | Spark 3.5 | https://learn.microsoft.com/en-us/azure/synapse-analytics/spark/apache-spark-version-support |
| Fabric | the workspace default; Runtime 2.0 for new workspaces (Spark 4.1) | https://learn.microsoft.com/en-us/fabric/data-engineering/runtime |
| Google Cloud serverless batch and cluster | runtime 2.3; image 2.3-debian12 | https://docs.cloud.google.com/dataproc-serverless/docs/concepts/versions/dataproc-serverless-versions |
| Terraform provider for Databricks | = 1.149.0 | https://registry.terraform.io/providers/databricks/databricks |

## 5. Cost estimates

Exchange rate: Reserve Bank of Australia, A$1 = US$0.6474 on 21 December 2026. The arithmetic and the prices are in Section N.7.4 of each chapter.

| Chapter | v0.10 | Since v0.11 | Why it changed |
|---|---|---|---|
| 19 | AUD 0.000124 | about AUD 0.00035 | Two zones are filled, and the lab makes more requests |
| 22 | AUD 0.00000003 | about AUD 0.0142 | The probe container (planned limit: ten minutes) is new |
| 25 | AUD 0.00000004 | about AUD 0.00000007 | Two zones are filled |
| 27 | AUD 0.00 | AUD 0.00 within free limits | The lab now loads the two small tables (315 bytes) |
| other 26 | pending | pending | The usage is not known before a run (SB2R1-024) |

These are estimates from planned sizes and not measured costs.

## 6. Open before a real run

- No `terraform validate` and no CLI dry run was done (SB2R1-029). Terraform was not started, because `terraform init` downloads the provider. The file was parsed as HCL only.
- In Chapter 15, replace the version tags of the GitHub actions with commit SHAs that you have reviewed.
- Chapter 23 needs a Fabric capacity, and one step is done by hand in the Fabric notebook.
- Chapter 21 needs the account-level roles `EMR_DefaultRole` and `EMR_EC2_DefaultRole`. The teardown leaves them, because the account shares them.
