# Spark in Industry: Cloud Deployment and Operations

Companion labs, Healix teaching fixtures, and exercise specifications for Book 2 of the Spark Mastery Series, *Spark in Industry: Cloud Deployment and Operations*, by Muhammad Salah-ud-Din, published by Alghani Innotech.

This folder holds the draft v0.13 platform labs, fixtures and exercise specifications. Databricks platform labs have recorded live runs from 23 to 26 December 2026: 13 of the 15 Databricks labs in Chapters 1–18 passed `up.sh`, `lab.sh`, `verify.sh` and `down.sh`; b2-ch07 and b2-ch18 passed `verify.sh`, but `down.sh` refused the teardown. b2-ch04, b2-ch15 and b2-ch16 have no passing run, and b2-ch28 to b2-ch30 and the AWS, Azure and Google Cloud labs have no recorded run. The record is [`docs/DATABRICKS-RUN-LEDGER-v0.13.md`](docs/DATABRICKS-RUN-LEDGER-v0.13.md). Colab exercise notebooks will be added next.

Book manuscript chapters stay with the book. This repository publishes the companion code, fixtures, specs, and runner documentation.

## Folder layout

| Path | Contents |
|---|---|
| [`infra/`](infra/) | Shared library [`infra/lib/`](infra/lib/) and 30 platform lab folders, [`infra/b2-ch01/`](infra/b2-ch01/) through [`infra/b2-ch30/`](infra/b2-ch30/) |
| [`fixtures/`](fixtures/) | Healix teaching fixtures for Chapters 1–30, including the shared practice-week inputs in [`fixtures/inputs/`](fixtures/inputs/) |
| [`answers/`](answers/) | The worked answers for the incidents F1–F10 of Chapters 29 and 30 ([`answers/answers.md`](answers/answers.md)), kept apart from the learner lab folders |
| [`specs/`](specs/) | 61 exercise specification files |
| [`docs/`](docs/) | Runner notes: [`docs/INFRA-AND-COST-v0.13.md`](docs/INFRA-AND-COST-v0.13.md), [`docs/STAGING-BRIEF-BOOK2-v0.13.md`](docs/STAGING-BRIEF-BOOK2-v0.13.md), [`docs/FIXTURES-AND-DERIVATIONS-v0.13.md`](docs/FIXTURES-AND-DERIVATIONS-v0.13.md) and [`docs/DATABRICKS-RUN-LEDGER-v0.13.md`](docs/DATABRICKS-RUN-LEDGER-v0.13.md), with the earlier versions kept beside them |

Each lab folder has `up.sh`, `lab.sh`, `verify.sh`, `down.sh`, `README.md`, and `expected-evidence.json`, plus the job files that those scripts name. Shared helpers live in [`infra/lib/b2lab.sh`](infra/lib/b2lab.sh) and [`infra/lib/check_evidence.py`](infra/lib/check_evidence.py). Chapter 23 also has [`infra/b2-ch23/fabric_notebook.ipynb`](infra/b2-ch23/fabric_notebook.ipynb), which the learner imports into Fabric.

## Run order and lifecycle

Run one chapter at a time, from the lab folder:

```bash
cd spark-in-industry/infra/b2-ch01
bash up.sh
bash lab.sh
bash verify.sh
bash down.sh
```

1. `up.sh` creates the lab resources. It stops if resources of that lab already exist, or if a listing command fails.
2. `lab.sh` carries out the lab steps and writes evidence under `.state/evidence/`.
3. `verify.sh` compares each evidence file with the rules in `expected-evidence.json`. A file that only exists does not pass. `verify.sh` changes nothing.
4. `down.sh` removes the lab resources, lists again, and prints one of three verdicts: `TEARDOWN PASSED`, `TEARDOWN FAILED`, or `TEARDOWN NOT PROVEN`. Only `TEARDOWN PASSED` returns exit code 0. A listing that fails, or that returns something other than JSON, is an error. `down.sh` fails on those CLI errors. Run `down.sh` also when an earlier step failed.

After a proven teardown, `down.sh` moves `.state` to `.archive/<time>`. Evidence stays in `.state` when teardown is not proven.

Each lab README names the evidence files for that chapter and the rules that `expected-evidence.json` applies. Some chapters also ask the learner to fill in a form by hand: `fabric-pack.json` in Chapter 23, `report.json` in Chapter 24, and `post-incident-report.json` in Chapter 28.

Collect three screenshots for each chapter:

1. One from the walkthrough step named in that chapter's lab README (the created resources, or the platform view of the lab).
2. One of the finished run, or of the created objects, in the workspace or cloud console.
3. One of the last line of `down.sh`.

Read the lab README before the first command. It lists the CLI, sign-in, and permissions that the lab needs. Sign in with the platform CLI. Do not put tokens, keys, or passwords in the repository.

## Chapters

| Chapter | Title | Platform | Lab |
|---|---|---|---|
| 1 | The four zones in a Unity Catalog volume | Databricks | [`infra/b2-ch01/README.md`](infra/b2-ch01/README.md) |
| 2 | A job that runs as a service principal | Databricks | [`infra/b2-ch02/README.md`](infra/b2-ch02/README.md) |
| 3 | Libraries from a volume, and the outbound path | Databricks | [`infra/b2-ch03/README.md`](infra/b2-ch03/README.md) |
| 4 | A pinned runtime and a wheel on classic compute | Databricks | [`infra/b2-ch04/README.md`](infra/b2-ch04/README.md) |
| 5 | Governed tables, their details and their history | Databricks | [`infra/b2-ch05/README.md`](infra/b2-ch05/README.md) |
| 6 | A three-task job with a schedule and retries | Databricks | [`infra/b2-ch06/README.md`](infra/b2-ch06/README.md) |
| 7 | A budget alert, tags, and a proven cleanup | Databricks | [`infra/b2-ch07/README.md`](infra/b2-ch07/README.md) |
| 8 | First run in the workspace, compared by SHA-256 | Databricks | [`infra/b2-ch08/README.md`](infra/b2-ch08/README.md) |
| 9 | OPTIMIZE, VACUUM and time travel on a Delta table | Databricks | [`infra/b2-ch09/README.md`](infra/b2-ch09/README.md) |
| 10 | Dev and prod catalogs with least privilege | Databricks | [`infra/b2-ch10/README.md`](infra/b2-ch10/README.md) |
| 11 | Row filter, column mask and the audit trail | Databricks | [`infra/b2-ch11/README.md`](infra/b2-ch11/README.md) |
| 12 | Three nights of changes applied with MERGE | Databricks | [`infra/b2-ch12/README.md`](infra/b2-ch12/README.md) |
| 13 | A multi-task job with parameters | Databricks | [`infra/b2-ch13/README.md`](infra/b2-ch13/README.md) |
| 14 | One bundle, two targets | Databricks | [`infra/b2-ch14/README.md`](infra/b2-ch14/README.md) |
| 15 | A pull request, a gate and a deployment | Databricks | [`infra/b2-ch15/README.md`](infra/b2-ch15/README.md) |
| 16 | Catalogs, tables and grants from Terraform | Databricks | [`infra/b2-ch16/README.md`](infra/b2-ch16/README.md) |
| 17 | An events stream that stops and restarts | Databricks | [`infra/b2-ch17/README.md`](infra/b2-ch17/README.md) |
| 18 | A failed run, its notification and the alert record | Databricks | [`infra/b2-ch18/README.md`](infra/b2-ch18/README.md) |
| 19 | Zone prefixes, one job role, and two refused actions | AWS | [`infra/b2-ch19/README.md`](infra/b2-ch19/README.md) |
| 20 | A Glue 6.0 job around the unchanged code | AWS | [`infra/b2-ch20/README.md`](infra/b2-ch20/README.md) |
| 21 | The unchanged job on a transient EMR cluster | AWS | [`infra/b2-ch21/README.md`](infra/b2-ch21/README.md) |
| 22 | One role for reading, folder permissions for writing | Azure | [`infra/b2-ch22/README.md`](infra/b2-ch22/README.md) |
| 23 | The same job on Synapse Spark and Fabric Spark | Azure / Fabric | [`infra/b2-ch23/README.md`](infra/b2-ch23/README.md) |
| 24 | A recommendation from the two runs of Chapter 23 | Azure | [`infra/b2-ch24/README.md`](infra/b2-ch24/README.md) |
| 25 | Managed folders, one service account, two refused actions | Google Cloud | [`infra/b2-ch25/README.md`](infra/b2-ch25/README.md) |
| 26 | One job, a serverless batch and a small cluster | Google Cloud | [`infra/b2-ch26/README.md`](infra/b2-ch26/README.md) |
| 27 | Reconciliation in BigQuery, by key and not by total | Google Cloud | [`infra/b2-ch27/README.md`](infra/b2-ch27/README.md) |
| 28 | The run that was green and empty | Databricks | [`infra/b2-ch28/README.md`](infra/b2-ch28/README.md) |
| 29 | A removed permission and a mixed-up target | Databricks | [`infra/b2-ch29/README.md`](infra/b2-ch29/README.md) |
| 30 | A lost checkpoint, overlapping runs and leftovers | Databricks | [`infra/b2-ch30/README.md`](infra/b2-ch30/README.md) |

Chapter 24 creates no cloud resource. It reads the archived evidence of Chapter 23.

## Independent runner

Use [`docs/STAGING-BRIEF-BOOK2-v0.13.md`](docs/STAGING-BRIEF-BOOK2-v0.13.md) for the per-chapter staging notes, [`docs/INFRA-AND-COST-v0.13.md`](docs/INFRA-AND-COST-v0.13.md) for the lab rules, versions, and cost estimates, and [`docs/FIXTURES-AND-DERIVATIONS-v0.13.md`](docs/FIXTURES-AND-DERIVATIONS-v0.13.md) for the fixture records and derived values.

Run the labs on the author's registered Databricks, AWS, Azure, and Google Cloud accounts. Return, for each chapter, the evidence files, the three screenshots, the teardown line, and a record of the menus, steps, and commands used.

## License

Code in this folder is under the MIT License ([`LICENSE`](../LICENSE), copyright (c) 2026 Muhammad Salah-ud-Din). Healix teaching data is under CC BY 4.0 ([`LICENSE-DATA`](../LICENSE-DATA)). Book text stays with the book, under CC BY-NC-ND 4.0.
