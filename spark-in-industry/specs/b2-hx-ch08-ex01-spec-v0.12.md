# b2-hx-ch08-ex01 — Move the weekly pack and compare it with Book 1 (guided)
## 1. Identity
b2-hx-ch08-ex01 · Book 2 Chapter 8 · Guided · Verification: Colab for the core Spark code and the comparison with Book 1; platform lab on Databricks, pending real platform run.
## 2. Objective
Write move_config.py, build the lake layout, run the unchanged capstone with the Book 2 configuration, compare outputs and code with Book 1 by SHA-256, do Section 8.6, and write the move note.
## 3. Brief
Healix has chosen Databricks as its managed platform. Arun's instruction for the first step is short: "Move the weekly pack, and don't change a number." Ravi adds the engineer's version: "The code that computes the pack must be the same code. Only where it reads and writes may change, and that belongs in configuration." The risk is subtle. A move that quietly changes a path can make the job read old inputs, or write somewhere nobody reads. A move that quietly changes code can change a result. So the move needs two proofs: the outputs equal Book 1's, and the code is the Book 1 code.
## 4. Starter intent
Starter provides the chapter inputs, the fixture record, the checks as failing stubs, and a skeleton of the learner module. Learner module: Write labs/b2-ch08/move_config.py with load_config(path), resolve(lake_root, relative_path) that refuses absolute paths and paths that escape the root, and config_diff(book1, book2).
## 5. Expected starter behavior (design intent)
The starter runs without error but fails the chapter checks until the learner completes the module; the completed module passes: M0 Inputs: Every input file's SHA-256 equals its Book 1 value; M1 Code unchanged: The capstone and transformation files have their Book 1 SHA-256 values; M2 Config only: The configuration diff between Book 1 and Book 2 touches only paths and environment settings; M3 No absolute paths: No configured path is absolute or points outside the lake root; M4 Same outputs: The pack's tables and manifest have the Book 1 SHA-256 values; M5 Rerun: A second run leaves the same outputs and prints the same lines
## 6. Acceptance
Completed module passes M0, M1, M2, M3, M4, M5; a rerun gives the same results; Section 8.6 experiments recorded with predictions; the chapter note written; evidence returned as listed below.
## 7. Expected-evidence lines
M0 PASS; M1 PASS; M2 PASS; M3 PASS; M4 PASS; M5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (the Databricks workspace): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch08 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch08/config/book1-laptop.toml` | 3 | 104 | `14942a2526135d47dbbf25e0d9bfed59830a0d3781b53b033d9bee93ceeca8f8` |
| `b2-ch08/config/dev.toml` | 6 | 185 | `174ef0c130408d8013434141958f5b330b92ab74653c3f26514a1d459aae8c9b` |
| `b2-ch08/config/prod.toml` | 6 | 186 | `51b02781586579d40512c82c266521dfe3e9328baae05d0091be04f6b557e13d` |
| `b2-ch08/ex02/config-dev.toml` | 7 | 224 | `1f6948987510f6378950515794b84eaac7cd5e1a57b5524ea1d51829bf38b95d` |
| `inputs/ch34/extract-2026-03-29.csv` | 175 | 14296 | `ca27b1fd844ebcac8ac35cd2ea0e5e1b4b619843b2b4bac9ab100fc83705b5bd` |
| `inputs/ch34/extract-2026-03-30.csv` | 27 | 2356 | `c36911b6cd1fd8116bd5ae08e7ee675b5b325cc001428e53d83fcad266816df7` |
| `inputs/ch34/extract-2026-03-31.csv` | 34 | 2964 | `4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340` |
| `inputs/ch34/extract-2026-04-01.csv` | 29 | 2530 | `93692aa9ea20001eac3fd022235f56fe1557fe4b43e6dceeec528a1975902513` |
| `inputs/ch34/extract-2026-04-02.csv` | 33 | 2880 | `0a3034ac8418bca369dff95ad8522e7ab17f4e2b5f5b86a0a6c8de318249e8d4` |
| `inputs/ch34/extract-2026-04-03.csv` | 29 | 2513 | `5089fad8623c7cb46f0d2cf4cf95b1ba3e641df7171e4676c23023a9d3fed147` |
| `inputs/ch34/extract-2026-04-04.csv` | 33 | 2873 | `6411e4365bd3926d764bb19b53d2199be031bf151e1ea37763b734a0df9e463c` |
| `inputs/ch34/extract-2026-04-05.csv` | 22 | 1940 | `608b840b6eb8f292eab5da8902405cdff5598cd7ed22d2b0804ff8bed6b54a22` |
| `inputs/ch34/facilities.csv` | 4 | 226 | `1f6b1e7ba61df157eee0a30a90a3eb81e51b2f540d5f85cdbbf7dce07983a645` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| dev config keys | `["bronze", "gold", "lake_root", "landing", "silver", "week_start"]` |
| keys that differ between dev and prod | `["lake_root"]` |
| lake_root dev / prod | `["output/b2-ch08/dev/lake", "output/b2-ch08/prod/lake"]` |
| zone paths identical in dev and prod (relative to lake_root) | `[true, true, true, true]` |
| Book 1 laptop config keys | `["input_dir", "output_dir", "week_start"]` |
| ex02 dev config keys not in the normal dev config (laptop paths) | `["input_dir"]` |
| ex02 laptop path present | `true` |
| resolved dev paths (lake_root/zone) | `{"bronze": "output/b2-ch08/dev/lake/bronze/appointments", "gold": "output/b2-ch08/dev/lake/gold/weekly_pack", "landing": "output/b2-ch08/dev/lake/landing/appointments", "silver": "output/b2-ch08/dev/lake/silver/appointments"}` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
