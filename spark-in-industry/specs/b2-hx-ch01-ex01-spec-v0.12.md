# b2-hx-ch01-ex01 — Build the four-zone layout and prove it (guided)
## 1. Identity
b2-hx-ch01-ex01 · Book 2 Chapter 1 · Guided build · Verification: Colab.
## 2. Objective
Build landing, bronze, silver and gold zones for the Chapter 34 practice week; keep landing immutable; write one manifest per run; prove the layout by listings, row counts and SHA-256, and prove gold equals the Book 1 pack.
## 3. Brief
Nightly Healix extracts now land in shared storage; nobody agreed where each stage writes. Deliver the layout and the proof.
## 4. Starter intent
Notebook and labs/b2-ch01/ with layout_rules.py skeleton (ZONES, zone_path, landing_listing, sha256_file, write_manifest) raising NotImplementedError; the application labs/b2-ch01/lake_layout.py staged complete except calls into the learner module. Inputs: Book 1 data/healix/ch34/practice extracts and facilities.csv, read-only, SHA-256 checked.
## 5. Stages
Land the inputs; record landing listing and SHA-256; copy (not move) to bronze by received_date; silver via unchanged Book 1 capstone logic; gold pack at week_start=2026-03-30; write manifest; rerun.
## 6. Acceptance checks
L0 inputs match Book 1 SHA-256; L1 landing unchanged; L2 no bronze/silver/gold file under landing; L3 every landing extract in bronze and in the manifest; L4 gold equals Book 1 Chapter 34 practice pack (tables and SHA-256); L5 rerun identical. Starter fails; solution passes with exit 0 and VERIFY OK.
## 7. Negative cases
1a move instead of copy (L1 FAIL); 1b append unnamed silver (L5 FAIL); 1c stray file under landing (reported); 1d changed landed byte (L1 FAIL).
## 8. Expected-evidence lines
ZONE landing files=<n> sha_digest=<hex>; ZONE bronze …; ZONE silver rows=<n>; ZONE gold rows=<n> sha256=<hex>; LANDING unchanged=yes; MANIFEST inputs=<n> outputs=<n>; VERIFY L0..L5 PASS; VERIFY OK; exit code: 0; rerun prints identical lines.

## Environment and evidence
- Official test environment: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

- Platform labs: real labs on the author's registered accounts (Databricks, AWS, Azure, GCP), pending real platform run. Workbook screenshots and platform outputs stay marked pending until then; no platform result is presented as verified.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch01/README.md` | 1 | 275 | `8eaf83c732f26e52d05009011bb9d433d0a2000719a8dc171dc22bd8834e187d` |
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
| input extract-2026-03-29.csv: data lines, bytes, sha256 | `[175, 14296, "ca27b1fd844ebcac8ac35cd2ea0e5e1b4b619843b2b4bac9ab100fc83705b5bd"]` |
| input extract-2026-03-30.csv: data lines, bytes, sha256 | `[27, 2356, "c36911b6cd1fd8116bd5ae08e7ee675b5b325cc001428e53d83fcad266816df7"]` |
| input extract-2026-03-31.csv: data lines, bytes, sha256 | `[34, 2964, "4cfd32028047345be871cb3717f45a364c0cb569cf6f4182f7fc0609be987340"]` |
| input extract-2026-04-01.csv: data lines, bytes, sha256 | `[29, 2530, "93692aa9ea20001eac3fd022235f56fe1557fe4b43e6dceeec528a1975902513"]` |
| input extract-2026-04-02.csv: data lines, bytes, sha256 | `[33, 2880, "0a3034ac8418bca369dff95ad8522e7ab17f4e2b5f5b86a0a6c8de318249e8d4"]` |
| input extract-2026-04-03.csv: data lines, bytes, sha256 | `[29, 2513, "5089fad8623c7cb46f0d2cf4cf95b1ba3e641df7171e4676c23023a9d3fed147"]` |
| input extract-2026-04-04.csv: data lines, bytes, sha256 | `[33, 2873, "6411e4365bd3926d764bb19b53d2199be031bf151e1ea37763b734a0df9e463c"]` |
| input extract-2026-04-05.csv: data lines, bytes, sha256 | `[22, 1940, "608b840b6eb8f292eab5da8902405cdff5598cd7ed22d2b0804ff8bed6b54a22"]` |
| input facilities.csv: data lines, bytes, sha256 | `[4, 226, "1f6b1e7ba61df157eee0a30a90a3eb81e51b2f540d5f85cdbbf7dce07983a645"]` |
| landing listing: number of files | `9` |
| landing total data lines | `386` |
| silver appointments (latest state, all appointments): rows | `171` |
| silver appointments in practice week: rows | `170` |
| practice extracts: raw data lines / quarantined | `[382, 6]` |
| silver appointments canonical text SHA-256 | `"a2d302c171a6ba0c04fd5d649495ed3e98f8bccdd614b16dcbfe76124738f77b"` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
