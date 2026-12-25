# b2-hx-ch23-ex01 — Write wrappers for Synapse and Fabric and compare outputs (guided)
## 1. Identity
b2-hx-ch23-ex01 · Book 2 Chapter 23 · Guided · Verification: Colab: job wrappers with Azure configuration calling the unchanged Book 1 transformations; platform lab on Azure Synapse and Microsoft Fabric, pending real platform run.
## 2. Objective
Write azure_wrapper.py, run both targets, compare with the reference pack, compare mappings, do Section 23.6, and write the Azure jobs note.
## 3. Brief
The Azure partner must choose between Azure Synapse Analytics Spark and Microsoft Fabric Spark for the weekly pack. Before choosing, it wants both to produce the pack, with the same numbers. In a trial, one of the two produced an empty pack. The two mappings used different lakehouse paths, and one pointed at an empty folder.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch23/azure_wrapper.py with resolve_params(definition, supplied, target), resolve_paths(mapping, params, target) and run(params).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: Y0 Parameters resolved: Required parameters supplied for each target; Y1 Code unchanged: Transformation files have their Book 1 SHA-256 values; Y2 Same outputs: Each target's pack equals the reference pack by row counts and SHA-256; Y3 Mappings agree: Synapse and Fabric mappings read the same inputs and write corresponding outputs; Y4 Lakehouse mapping: Tables and lakehouse paths map correctly; Y5 Rerun: A second run leaves the same outputs
## 6. Acceptance
Completed module passes Y0, Y1, Y2, Y3, Y4, Y5; a rerun gives the same results; Section 23.6 experiments recorded with predictions; the chapter deliverable written; evidence returned as listed below.
## 7. Expected-evidence lines
Y0 PASS; Y1 PASS; Y2 PASS; Y3 PASS; Y4 PASS; Y5 PASS; VERIFY OK

## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (Synapse Spark and Fabric Spark): a real lab on the author's registered accounts (Azure and Microsoft Fabric), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch23 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch23/ex02/fabric-mapping.json` | 11 | 195 | `0fbc36659e063d17ad0b3f67b70224766fb8dbf6f54b7039f9e0b9dbdcdb30b7` |
| `b2-ch23/fabric-mapping.json` | 11 | 188 | `d66616b0f1f5db53a04cb6142a5b4610ad64b3a24b1d4e3df5c855cecc3cbd8e` |
| `b2-ch23/synapse-mapping.json` | 10 | 156 | `07b45208a4181596b9b573f711dce679572b5f4ac48bd3dcbd9b3a610aab88e9` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| synapse and fabric input paths equal | `true` |
| synapse and fabric output paths equal | `true` |
| synapse and fabric parameter lists equal | `true` |
| ex02 fabric input differs from normal fabric input | `true` |
| ex02 fabric default lakehouse differs | `true` |
| ex02 fabric input / default lakehouse | `["Files/landing-archive/", "healix-other"]` |

Pending (not fixed values):

- outputs of Synapse and Fabric runs — recorded by the real platform run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
