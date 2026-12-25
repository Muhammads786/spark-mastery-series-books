# b2-hx-ch07-ex01 — Tag, record, clean up and prove (guided)
## 1. Identity
b2-hx-ch07-ex01 · Book 2 Chapter 7 · Guided build · Verification: Colab model (resources modeled as folders, files, tables).
## 2. Objective
Tag resources, record usage, clean up, prove with a leftover listing. No prices.
## 3. Brief
A forgotten test cluster ran all weekend and had no tags.
## 4. Starter intent
usage.py skeleton raising NotImplementedError; lab-resources.json.
## 5. Acceptance checks
K0 tagged; K1 recorded; K2 leftovers before cleanup equal created; K3 empty after; K4 report agrees with listing; K5 kept resources listed separately.
## 6. Negative cases
7a untagged; 7b keep; 7c cleanup skipped; 7d report without checking.
## 7. Expected-evidence lines
RESOURCE <id> tags=<k=v,…> state=created|kept|removed; LEFTOVERS before=<n> after=<n>; CLEANUP REPORT agrees=yes; VERIFY OK.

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
| `b2-ch07/ex02/cleanup-rules.json` | 7 | 107 | `7da255324bbd541dcb3d86528099b36134d489843ccdbac42efd50fefe62da22` |
| `b2-ch07/lab-resources.json` | 84 | 1610 | `565e817a370726c898131af9c90edf326ea5095c0042834d716f192925e8ff94` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| resources in lab list | `8` |
| to remove (keep=no) | `["compute-interactive", "staging/run-001/", "staging/run-002/"]` |
| to keep (keep=yes) | `["bronze/", "gold/", "healix_gold.weekly_pack", "landing/", "silver/"]` |
| leftovers after correct cleanup (keep=no removed) | `[]` |
| ex02 leftovers after cleanup that reports success | `["staging/run-001/", "staging/run-002/"]` |
| ex02 cleanup reports | `"success"` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
