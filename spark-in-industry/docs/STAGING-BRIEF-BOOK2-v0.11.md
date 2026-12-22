# Staging brief — Book 2 (Spark in Industry), draft v0.11

23 December 2026 (Australia/Sydney). Prepared for the coding companion. This brief has not been sent to anyone; it is a file for the parent to pass on when the author agrees.

## Rules for staging

- **Static checks only.** Agents stage notebooks, labs, fixtures and tests and check them statically (syntax, structure, file lists, hashes of fixtures). They run no Spark, no notebooks, no Colab, no builds and no platform steps. The author and his team run and verify every exercise themselves, in Google Colab opened from GitHub, and supply the evidence.
- **Nothing is committed or pushed without the author's go-ahead.** The GitHub folder below is proposed only. The Book 2 folder is not yet on GitHub.
- **Fixtures and derivations first.** The fixture records are written and the derivations were computed twice (plain Python and SQLite) in draft v0.9; all compared values agree. Items that need Spark, Delta or platform semantics stay pending (listed per chapter below and in the fixtures file). No chapter is staged with a pending item treated as fixed. See FIXTURES-AND-DERIVATIONS-v0.9.md.
- **Platform labs are real labs, pending real platform run** on the author's registered Databricks, AWS, Azure and GCP accounts. Prepare the steps, the inputs to upload and the evidence list, but run nothing. Screenshots and platform outputs stay as placeholders until the real run.
- Platform facts cite official documentation with the as-of date 22 December 2026 where confirmed; see PLATFORM-FACTS-v0.11.md. Menu paths and commands are recorded by the real run.

## Proposed repository layout

Repository: https://github.com/Muhammads786/spark-mastery-series-books. Proposed Book 2 folder: `spark-in-industry/`.

```
spark-in-industry/
  README.md
  data/            inputs, including copies of the Book 1 Chapter 34 practice-week extracts (read-only)
  config/          dev and prod configuration
  labs/b2-chNN/    chapter application, learner module, checks, notes and broken copies for ex02
  notebooks/       one Colab notebook per chapter, opened from GitHub
  fixtures/        fixture records with SHA-256 values
  derivations/     the two independent derivations per chapter, with their comparison
  platform/        platform lab steps per chapter, prepared for later real runs (not run)
  infra/b2-chNN/   up, lab, verify and down scripts for each platform lab (Terraform in Chapter 16 only); written in v0.11, not run
  evidence/        run evidence supplied by the author and his team
```

## Colab from GitHub

Each chapter notebook is opened in Google Colab from GitHub, for example `https://colab.research.google.com/github/Muhammads786/spark-mastery-series-books/blob/<branch>/spark-in-industry/notebooks/b2-chNN.ipynb`. The branch and the final address are confirmed only after the author's go-ahead to commit. Pins follow Book 1: Python 3.13, Java 21, PySpark 4.1.1, local[2], and delta-spark 4.3.1 where Delta is used. The notebook installs pinned dependencies, runs the chapter application in normal mode and rerun mode, runs the checks, and saves outputs and evidence. The chapter text carries [COMPANION LINK: b2-chNN notebook — pending; the Book 2 folder is not yet on GitHub] until then.

## Per chapter

### Chapter 1

- **Chapter files to stage:** `labs/b2-ch01/lake_layout.py`, `labs/b2-ch01/layout-note.md`, `labs/b2-ch01/layout_rules.py`
- **Notebook:** `notebooks/b2-ch01.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch01-ex01 — Build the four-zone layout and prove it (guided), b2-hx-ch01-ex02 — The silver job that wrote into landing (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch01 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch01/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch01 — 15 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** L0 Inputs; L1 Landing unchanged; L2 Zones separate; L3 Accounted; L4 Same as Book 1; L5 Rerun
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** creating the four zone prefixes in the Databricks reference workspace or a cloud bucket. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 2

- **Chapter files to stage:** `labs/b2-ch02/access-note.md`, `labs/b2-ch02/healix_access.py`, `labs/b2-ch02/policy.py`
- **Notebook:** `notebooks/b2-ch02.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch02-ex01 — Give the weekly job its own identity and prove its limits (guided), b2-hx-ch02-ex02 — The fallback to a personal token (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch02 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch02/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch02 — 13 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** A0 Policy valid; A1 Job identity; A2 No personal credential; A3 Allowed; A4 Denied
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** setting a job to run as a service principal and observing a permission denial. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 3

- **Chapter files to stage:** `labs/b2-ch03/healix_reach.py`, `labs/b2-ch03/reachability-note.md`, `labs/b2-ch03/reachability.py`
- **Notebook:** `notebooks/b2-ch03.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch03-ex01 — Write the dependency manifest and check it (guided), b2-hx-ch03-ex02 — The library installed at start-up (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch03 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch03/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch03 — 4 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** N0 Manifest valid; N1 All reachable; N2 No run-time download; N3 Failure captured; N4 Vendored
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** where a platform shows or configures egress restrictions and private endpoints, and how to install a library from a volume or bucket. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 4

- **Chapter files to stage:** `labs/b2-ch04/healix_repro.py`, `labs/b2-ch04/repro-note.md`, `labs/b2-ch04/versions.py`
- **Notebook:** `notebooks/b2-ch04.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch04-ex01 — Package, install and run with a version check (guided), b2-hx-ch04-ex02 — The unpinned dependency (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch04 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch04/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch04 — 18 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** R0 Build clean; R1 Installed from the wheel; R2 Versions match pins; R3 Book 1 unchanged; R4 Same outputs; R5 Two runs agree
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** choosing Databricks Runtime 18 LTS for a job's compute, and adding the wheel as a job library. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 5

- **Chapter files to stage:** `labs/b2-ch05/catalog-note.md`, `labs/b2-ch05/catalog_tables.py`, `labs/b2-ch05/healix_catalog.py`
- **Notebook:** `notebooks/b2-ch05.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch05-ex01 — Register and query tables by name, and show their history (guided), b2-hx-ch05-ex02 — The files deleted under an external table (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch05 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch05/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch05 — 3 expected values derived twice and agreeing (draft v0.9); pending: history rows (versions, operations); what dropping a managed vs external table leaves behind
- **Tests (checks):** C0 Catalog ready; C1 Registered; C2 Query by name; C3 Kind recorded; C4 History; C5 Drop behavior
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** creating a schema and tables in Unity Catalog, and reading Catalog Explorer details and history. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 6

- **Chapter files to stage:** `labs/b2-ch06/healix_schedule.py`, `labs/b2-ch06/operations-note.md`, `labs/b2-ch06/runner.py`
- **Notebook:** `notebooks/b2-ch06.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch06-ex01 — Define and run the task graph, rerun it, and prove nothing changed (guided), b2-hx-ch06-ex02 — The retry that doubled gold (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch06 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch06/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch06 — 7 expected values derived twice and agreeing (draft v0.9); pending: gold counts and SHA-256 after rerun/retry
- **Tests (checks):** S0 Definition valid; S1 Order; S2 Run log; S3 Rerun; S4 Retry; S5 Failure visible
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** defining a multi-task job with dependencies, a schedule and retries on the Databricks reference platform, and reading its run history. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 7

- **Chapter files to stage:** `labs/b2-ch07/cost-note.md`, `labs/b2-ch07/healix_cost.py`, `labs/b2-ch07/usage.py`
- **Notebook:** `notebooks/b2-ch07.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch07-ex01 — Tag, record, clean up and prove (guided), b2-hx-ch07-ex02 — The cleanup that missed staging (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch07 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch07/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch07 — 6 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** K0 Tagged; K1 Recorded; K2 Leftovers found; K3 Cleanup complete; K4 Honest report; K5 Kept on purpose
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** setting a budget alert, tagging resources, and checking for leftover compute and storage on the reference platform. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 8

- **Chapter files to stage:** `labs/b2-ch08/healix_move.py`, `labs/b2-ch08/move-note.md`, `labs/b2-ch08/move_config.py`
- **Notebook:** `notebooks/b2-ch08.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch08-ex01 — Move the weekly pack and compare it with Book 1 (guided), b2-hx-ch08-ex02 — The path left pointing at the old laptop folder (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch08 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch08/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch08 — 8 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** M0 Inputs; M1 Code unchanged; M2 Config only; M3 No absolute paths; M4 Same outputs; M5 Rerun
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** opening the workspace, viewing notebooks, jobs and compute, running the weekly pack with the Book 2 configuration, and comparing outputs. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 9

- **Chapter files to stage:** `labs/b2-ch09/healix_maintain.py`, `labs/b2-ch09/maintenance-note.md`, `labs/b2-ch09/maintenance.py`
- **Notebook:** `notebooks/b2-ch09.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch09-ex01 — Compact a year of nightly loads and prove the rows did not change (guided), b2-hx-ch09-ex02 — The vacuum that broke time travel (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch09 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch09/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch09 — 7 expected values derived twice and agreeing (draft v0.9); pending: file counts before/after compaction, history versions, VACUUM effects, time travel
- **Tests (checks):** D0 Table built; D1 Compacted; D2 Same rows; D3 History; D4 Time travel kept; D5 Vacuum recorded
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** running OPTIMIZE and VACUUM on a Delta table, reading file counts and history, and testing time travel. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 10

- **Chapter files to stage:** `labs/b2-ch10/healix_uc.py`, `labs/b2-ch10/namespace-note.md`, `labs/b2-ch10/namespace.py`
- **Notebook:** `notebooks/b2-ch10.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch10-ex01 — Plan the namespace and grants, and show allowed and denied actions (guided), b2-hx-ch10-ex02 — The dev job that pointed at prod (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch10 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch10/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch10 — 12 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** U0 Names valid; U1 Separated; U2 Grants least privilege; U3 Denied read; U4 Environment guard; U5 Ownership recorded
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** creating dev and prod catalogs or schemas, creating a volume, granting least privilege, and attempting a denied read. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 11

- **Chapter files to stage:** `labs/b2-ch11/governance-note.md`, `labs/b2-ch11/governance.py`, `labs/b2-ch11/healix_govern.py`
- **Notebook:** `notebooks/b2-ch11.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch11-ex01 — Build filters and masks, and check them per role (guided), b2-hx-ch11-ex02 — The second view that exposed patient identifiers (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch11 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch11/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch11 — 20 expected values derived twice and agreeing (draft v0.9); pending: enforcement of row filters, masks and views on the platform
- **Tests (checks):** G0 Views created; G1 Row filter; G2 Column mask; G3 Totals unchanged; G4 No exposure; G5 Audit
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** attaching a row filter and a column mask, querying as different roles, and reading audit records. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 12

- **Chapter files to stage:** `labs/b2-ch12/cdc-note.md`, `labs/b2-ch12/cdc.py`, `labs/b2-ch12/healix_cdc.py`
- **Notebook:** `notebooks/b2-ch12.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch12-ex01 — Apply the change feed and prove the table state and idempotency (guided), b2-hx-ch12-ex02 — The deleted appointment that came back (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch12 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch12/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch12 — 17 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** X0 Feed valid; X1 Latest per key; X2 State; X3 Deletes; X4 Idempotent; X5 Out of order
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** loading change files, applying MERGE with deletes, and reading table history. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 13

- **Chapter files to stage:** `labs/b2-ch13/healix_job.py`, `labs/b2-ch13/job-note.md`, `labs/b2-ch13/job_def.py`
- **Notebook:** `notebooks/b2-ch13.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch13-ex01 — Define and run the job with parameters (guided), b2-hx-ch13-ex02 — The missing dependency (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch13 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch13/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch13 — 7 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** J0 Definition valid; J1 Order; J2 Parameters; J3 Task values; J4 Retries; J5 Run results
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** creating a multi-task job, setting dependencies, parameters and retries, running it, and reading task results. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 14

- **Chapter files to stage:** `labs/b2-ch14/bundle-note.md`, `labs/b2-ch14/bundle_check.py`, `labs/b2-ch14/healix_bundle.py`
- **Notebook:** `notebooks/b2-ch14.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch14-ex01 — Write and validate the bundle, and render both targets (guided), b2-hx-ch14-ex02 — The prod target that inherited dev (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch14 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch14/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch14 — 8 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** B0 Parses; B1 Valid; B2 Targets; B3 Rendered; B4 Environments apart; B5 Diff
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** validating, deploying and running the bundle for dev and prod, and inspecting deployed jobs. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 15

- **Chapter files to stage:** `labs/b2-ch15/ci-note.md`, `labs/b2-ch15/ci_check.py`, `labs/b2-ch15/healix_ci.py`
- **Notebook:** `notebooks/b2-ch15.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch15-ex01 — Write the workflow and run its checks (guided), b2-hx-ch15-ex02 — The workflow that deployed despite failing tests (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch15 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch15/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch15 — 11 expected values derived twice and agreeing (draft v0.9); pending: actual GitHub Actions run results, approval prompts, logs
- **Tests (checks):** W0 Workflow parses; W1 Triggers; W2 Tests run; W3 Deploy depends on tests; W4 Prod from main; W5 No credentials
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** running the workflow on GitHub, reading check results, and viewing the deployment. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 16

- **Chapter files to stage:** `labs/b2-ch16/healix_tf.py`, `labs/b2-ch16/infra-note.md`, `labs/b2-ch16/tf_check.py`
- **Notebook:** `notebooks/b2-ch16.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch16-ex01 — Write the resource files and check them against the intended state (guided), b2-hx-ch16-ex02 — The hand-made grant (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch16 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch16/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch16 — 5 expected values derived twice and agreeing (draft v0.9); pending: terraform plan/apply output, state contents
- **Tests (checks):** T0 Parses; T1 Resources listed; T2 References; T3 Intended equals code; T4 Drift found; T5 No drift after fix
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** running terraform plan and apply, and comparing managed resources with the workspace. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 17

- **Chapter files to stage:** `labs/b2-ch17/events.py`, `labs/b2-ch17/healix_events.py`, `labs/b2-ch17/streaming-note.md`
- **Notebook:** `notebooks/b2-ch17.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch17-ex01 — Ingest, stop, restart and prove (guided), b2-hx-ch17-ex02 — The changed checkpoint path (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch17 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch17/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch17 — 9 expected values derived twice and agreeing (draft v0.9); pending: streaming checkpoint contents, restart and exactly-once behavior, output file layout
- **Tests (checks):** E0 Ingested; E1 Distinct; E2 Batch equals stream; E3 Restart; E4 Checkpoint; E5 Watermark
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** running the events stream into Delta, stopping and restarting it, and comparing counts. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 18

- **Chapter files to stage:** `labs/b2-ch18/healix_monitor.py`, `labs/b2-ch18/monitor.py`, `labs/b2-ch18/runbook.md`
- **Notebook:** `notebooks/b2-ch18.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch18-ex01 — Build the checks and the runbook (guided), b2-hx-ch18-ex02 — The freshness check on the wrong week (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch18 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch18/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch18 — 9 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** Q0 Inputs valid; Q1 Freshness; Q2 Row counts; Q3 Failures; Q4 Missed run; Q5 Tuning evidence
- **Platform lab (Databricks (reference platform; the author's Databricks accounts, including pay-as-you-go)), pending real platform run:** reading run history, setting failure notifications, and viewing monitoring information. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 19

- **Chapter files to stage:** `labs/b2-ch19/aws-storage-note.md`, `labs/b2-ch19/healix_aws_storage.py`, `labs/b2-ch19/s3_map.py`
- **Notebook:** `notebooks/b2-ch19.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch19-ex01 — Map storage to S3 and write the role policy (guided), b2-hx-ch19-ex02 — The policy that allowed a wider prefix (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch19 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch19/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch19 — 14 expected values derived twice and agreeing (draft v0.9); pending: actual S3/IAM enforcement and error texts on AWS
- **Tests (checks):** A0 Mapping valid; A1 Layout kept; A2 Least privilege; A3 Denial shown; A4 No keys; A5 Prefix scope
- **Platform lab (AWS), pending real platform run:** creating S3 prefixes for the zones, creating an IAM role and policy, uploading inputs, and showing a denied action. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 20

- **Chapter files to stage:** `labs/b2-ch20/aws-job-note.md`, `labs/b2-ch20/catalog_map.py`, `labs/b2-ch20/glue_wrapper.py`, `labs/b2-ch20/healix_glue.py`
- **Notebook:** `notebooks/b2-ch20.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch20-ex01 — Write the job wrapper and catalog mapping, and compare outputs (guided), b2-hx-ch20-ex02 — The parameter name mismatch (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch20 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch20/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch20 — 9 expected values derived twice and agreeing (draft v0.9); pending: output hashes of the Glue-written pack
- **Tests (checks):** G0 Parameters resolved; G1 Code unchanged; G2 Same outputs; G3 Catalog mapping; G4 Rerun; G5 Role
- **Platform lab (AWS), pending real platform run:** creating a Glue job with parameters, running it on the S3 prefixes, reading the Glue Data Catalog tables, and comparing outputs. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 21

- **Chapter files to stage:** `labs/b2-ch21/aws-migration-report.md`, `labs/b2-ch21/healix_aws_report.py`, `labs/b2-ch21/migration_report.py`
- **Notebook:** `notebooks/b2-ch21.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch21-ex01 — Write the comparison and the AWS migration report (guided), b2-hx-ch21-ex02 — The report that compared against the wrong reference (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch21 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch21/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch21 — 5 expected values derived twice and agreeing (draft v0.9); pending: comparison of EMR outputs with the reference pack
- **Tests (checks):** R0 Reference identified; R1 Correct reference; R2 Same outputs; R3 Template complete; R4 No invented prices; R5 Sources
- **Platform lab (AWS), pending real platform run:** creating or configuring EMR compute, running the unchanged Healix job, comparing outputs, and cleaning up. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 22

- **Chapter files to stage:** `labs/b2-ch22/azure-storage-note.md`, `labs/b2-ch22/azure_map.py`, `labs/b2-ch22/healix_azure_storage.py`
- **Notebook:** `notebooks/b2-ch22.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch22-ex01 — Map storage and identities on Azure (guided), b2-hx-ch22-ex02 — The managed identity granted at the wrong scope (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch22 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch22/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch22 — 8 expected values derived twice and agreeing (draft v0.9); pending: actual Azure RBAC enforcement and error texts
- **Tests (checks):** Z0 Mapping valid; Z1 Layout kept; Z2 Least privilege; Z3 Denial shown; Z4 No secrets; Z5 Scope
- **Platform lab (Azure (including Microsoft Fabric)), pending real platform run:** creating ADLS Gen2 containers and zone paths, viewing OneLake, assigning a role to a managed identity, and showing a denied action. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 23

- **Chapter files to stage:** `labs/b2-ch23/azure-jobs-note.md`, `labs/b2-ch23/azure_wrapper.py`, `labs/b2-ch23/healix_azure_jobs.py`
- **Notebook:** `notebooks/b2-ch23.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch23-ex01 — Write wrappers for Synapse and Fabric and compare outputs (guided), b2-hx-ch23-ex02 — The lakehouse path that read an empty folder (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch23 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch23/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch23 — 6 expected values derived twice and agreeing (draft v0.9); pending: outputs of Synapse and Fabric runs
- **Tests (checks):** Y0 Parameters resolved; Y1 Code unchanged; Y2 Same outputs; Y3 Mappings agree; Y4 Lakehouse mapping; Y5 Rerun
- **Platform lab (Azure (including Microsoft Fabric)), pending real platform run:** running the job on Synapse Spark, running it as a Fabric notebook with a lakehouse, and comparing outputs. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 24

- **Chapter files to stage:** `labs/b2-ch24/azure-migration-report.md`, `labs/b2-ch24/azure_report.py`, `labs/b2-ch24/healix_azure_report.py`, `labs/b2-ch24/synapse-fabric-note.md`
- **Notebook:** `notebooks/b2-ch24.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch24-ex01 — Write the Synapse versus Fabric note and the Azure migration report (guided), b2-hx-ch24-ex02 — The report with an unsourced platform fact (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch24 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch24/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch24 — 6 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** V0 Reference identified; V1 Same outputs; V2 Template complete; V3 Sources; V4 No invented prices; V5 Recommendation justified
- **Platform lab (Azure (including Microsoft Fabric)), pending real platform run:** reviewing the Synapse and Fabric runs, recording runtime details, and capturing evidence for the recommendation. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 25

- **Chapter files to stage:** `labs/b2-ch25/gcp-storage-note.md`, `labs/b2-ch25/gcp_map.py`, `labs/b2-ch25/healix_gcp_storage.py`
- **Notebook:** `notebooks/b2-ch25.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch25-ex01 — Map storage and service accounts on Google Cloud (guided), b2-hx-ch25-ex02 — The committed service account key (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch25 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch25/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch25 — 8 expected values derived twice and agreeing (draft v0.9); pending: actual Cloud Storage/IAM enforcement and error texts
- **Tests (checks):** C0 Mapping valid; C1 Layout kept; C2 Least privilege; C3 Denial shown; C4 Secret scan; C5 No key files
- **Platform lab (Google Cloud), pending real platform run:** creating Cloud Storage prefixes, creating a service account and role bindings, uploading inputs, and showing a denied action. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 26

- **Chapter files to stage:** `labs/b2-ch26/gcp-jobs-note.md`, `labs/b2-ch26/gcp_wrapper.py`, `labs/b2-ch26/healix_gcp_jobs.py`
- **Notebook:** `notebooks/b2-ch26.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch26-ex01 — Write the wrapper and compare serverless and cluster outputs (guided), b2-hx-ch26-ex02 — The runtime setting that changed a date (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch26 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch26/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch26 — 4 expected values derived twice and agreeing (draft v0.9); pending: effect of session time zone on dates computed by Spark, and runtime/cost comparisons
- **Tests (checks):** P0 Configuration valid; P1 Code unchanged; P2 Same outputs; P3 Config diff; P4 Runtime settings recorded; P5 Rerun
- **Platform lab (Google Cloud), pending real platform run:** submitting a serverless batch, submitting a cluster job, recording runtime settings, and comparing outputs. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 27

- **Chapter files to stage:** `labs/b2-ch27/gcp-migration-report.md`, `labs/b2-ch27/healix_gcp_report.py`, `labs/b2-ch27/reconcile.py`
- **Notebook:** `notebooks/b2-ch27.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch27-ex01 — Reconcile with the warehouse copy and write the report (guided), b2-hx-ch27-ex02 — The totals-only reconciliation (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch27 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch27/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch27 — 6 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** W0 Inputs valid; W1 Totals; W2 By key; W3 Checksums; W4 Mismatch list; W5 Report
- **Platform lab (Google Cloud), pending real platform run:** loading or defining the pack in BigQuery, creating an external table over Cloud Storage, running reconciliation queries, and comparing results. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 28

- **Chapter files to stage:** `labs/b2-ch28/healix_incident.py`, `labs/b2-ch28/incident-record.md`, `labs/b2-ch28/incident.py`
- **Notebook:** `notebooks/b2-ch28.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch28-ex01 — Work the example incident and write the record (guided), b2-hx-ch28-ex02 — The hand-edited outputs (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch28 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch28/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch28 — 7 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** I0 Evidence collected; I1 Symptom recorded; I2 Cause found; I3 Recovered; I4 Cleaned up; I5 Record complete
- **Platform lab (Databricks reference platform (other clouds where the incident needs them)), pending real platform run:** reading alerts and run history, opening the failed run's logs, and recording incident evidence. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 29

- **Chapter files to stage:** `labs/b2-ch29/healix_incidents_1.py`, `labs/b2-ch29/incident-records-f1-f4.md`, `labs/b2-ch29/incidents_data.py`
- **Notebook:** `notebooks/b2-ch29.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch29-ex01 — Diagnose and recover F1 and F2 (guided), b2-hx-ch29-ex02 — Diagnose and recover F3 and F4 (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch29 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch29/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch29 — 10 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** F1 diagnosed; F1 recovered; F2 diagnosed; F2 recovered; F3 diagnosed; F3 recovered; F4 diagnosed; F4 recovered
- **Platform lab (Databricks reference platform (other clouds where the incident needs them)), pending real platform run:** reproducing the permission and deployment incidents where safe, reading logs and deployment records, recovering, and recording cleanup. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

### Chapter 30

- **Chapter files to stage:** `labs/b2-ch30/final-defense.md`, `labs/b2-ch30/healix_incidents_2.py`, `labs/b2-ch30/incident-records-f5-f8.md`, `labs/b2-ch30/incidents_ops.py`
- **Notebook:** `notebooks/b2-ch30.ipynb`, opened in Colab from GitHub; runs the chapter application, normal mode and rerun, then the checks.
- **Labs (exercises):** b2-hx-ch30-ex01 — Diagnose and recover F5 and F6 (guided), b2-hx-ch30-ex02 — Diagnose and recover F7 and F8, then defend (independent break-fix and defense) (independent break-fix). Stage a starter for each (inputs, fixture record, checks as failing stubs, learner-module skeleton) and the broken copy for ex02.
- **Fixtures:** b2-ch30 — fixture files written and recorded with lines, bytes and SHA-256 in fixtures/b2-ch30/ and FIXTURES-AND-DERIVATIONS-v0.9.md (draft v0.9)
- **Derivation:** b2-ch30 — 6 expected values derived twice and agreeing (draft v0.9)
- **Tests (checks):** F5 diagnosed; F5 recovered; F6 diagnosed; F6 recovered; F7 diagnosed; F7 recovered; F8 diagnosed; F8 recovered; Defense
- **Platform lab (Databricks reference platform (other clouds where the incident needs them)), pending real platform run:** reviewing streaming checkpoints, reviewing job schedules and concurrency settings, and recording cleanup. Prepare: the step list, files to upload, identities and permissions needed, screenshots to capture (start, result, cleanup), outputs to record, and cleanup steps.

## Lab scripts in v0.11

Each platform lab (Chapters 1–30) has up.sh, lab.sh, verify.sh and down.sh in infra/b2-chNN/, with a README, expected evidence values and every job file that the scripts name. The scripts have not been run. Staging still has to run the CLI dry checks and terraform validate, and to pin the GitHub actions of Chapter 15 to commit SHAs. See INFRA-AND-COST-v0.11.md for the rules and the versions.

The cost line of 26 labs stays [ESTIMATED COST: pending cited price and real run]; the time line of all 30 labs stays [WALL-CLOCK TIME: pending real run].

## Status in draft v0.11

- Static checks passed for all scripts and data files. No script was run and no cloud was called.
- Open placeholders: 519 (PLACEHOLDER-REGISTER-v0.11.md).

## Status in draft v0.9 (carried)

- Platform facts: 111 of 137 confirmed (1 only in part), 7 still unconfirmed, 19 left for the real run; see PLATFORM-FACTS-v0.11.md.
- Fixtures: written for Chapters 1–30 under fixtures/, with records.
- Derivations: 272 compared, 272 agree, 0 disagree; Chapter 22 was remodeled in v0.7 and the prod identity deleting in prod landing stays DENY; 15 items pending because they need Spark, Delta or platform semantics or a real run.
- Open placeholders: 613 (see PLACEHOLDER-REGISTER-v0.9.md): the 463 open in v0.8, plus 150 added in v0.9 (90 infra/ script placeholders, 30 cost lines, 30 time lines).
- v0.9 editorial items: padding removed in Chapters 15, 18 and 23–30; Chapter 27 example table filled with derived fixture values; Chapter 12 worked example kept as a separate designed example with its reason; Healix kept (D-058, 27 October 2026). See REVIEW-NOTES-v0.9.md.
- Exercise specs: relabeled v0.9; content unchanged.
- Exercise specs: 60 specs reviewed against the chapters and fixtures and labeled v0.9; each now lists its chapter's fixture record and agreed expected values.
- Chapter 22 remodel: role assignments at container scope or higher plus ADLS directory ACLs; prod identity deleting in prod landing stays DENY. Chapter 16 grants.tf argument renamed to table; Chapter 25 bindings marked as managed folders; Chapter 14 bundle values moved into job parameters.
- Readiness per chapter and the decisions needed from the author: see STAGING-READINESS-v0.9.md.

## Evidence to return

For each chapter the author and his team return the executed Colab notebook (opened from GitHub), the check results, output files with SHA-256 values, and the environment capture. After a real platform run they return the screenshots and platform outputs for the Workbook section, and the record of menus, steps and commands used.
