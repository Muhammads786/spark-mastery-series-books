# b2-hx-ch17-ex02 — The changed checkpoint path (independent break-fix)
## 1. Identity
b2-hx-ch17-ex02 · Book 2 Chapter 17 · Independent break-fix · Verification: Colab with Structured Streaming from files; platform lab on Databricks, pending real platform run. Platform name for streaming tables: to verify.
## 2. Objective
A changed checkpoint path reprocessed all events and duplicated rows. Diagnose it from counts and the checkpoint listing, fix it, and prove E1–E4.
## 3. Brief
Check-in and reminder events now arrive through the day as files. The weekly pack should use check-in events to confirm attendance. After a restart, the bronze events table had duplicate events, and attendance counts were too high.
## 4. Starter intent
Starter includes the faulty copy: ex02 stream copy — A stream whose checkpoint path changed between runs. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch17-ex02, compare row count with distinct event IDs. If rows exceed distinct IDs, events were duplicated. List the checkpoint folder: if there are two checkpoint paths, or the path differs between runs, the stream restarted from the beginning. The fix uses one stable checkpoint path.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (E0, E1, E2, E3, E4, E5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: E0 PASS; E1 PASS; E2 PASS; E3 PASS; E4 PASS; E5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (streaming on Databricks): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch17 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch17/events-batch-1.json` | 10 | 1407 | `a8267718b646112ba986c13f3748a4eeb7c61fbcd5394efcd8601cbd3200cdbb` |
| `b2-ch17/events-batch-2.json` | 10 | 1407 | `273e1ab0cf37bc37ac73b5f9174cc1bed02d86d3c5016c25a6e6b13641eb324e` |
| `b2-ch17/events-batch-3-redelivery.json` | 2 | 282 | `f9df8aed8600e5994958e03a907fcfc8b88d42abf75bf15ba9ebc4b549dc41c8` |
| `b2-ch17/ex02/checkpoint-paths.json` | 4 | 72 | `7bec28b8034fa02a6bd02207b112df79cea2284a2b65de90896f5a464aeb100c` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| batch 1: events / distinct event ids | `[10, 10]` |
| batch 2: events / distinct event ids | `[10, 10]` |
| batch 3: events / distinct event ids | `[2, 2]` |
| all batches incl. redelivery: events / distinct event ids | `[22, 20]` |
| redelivered event ids (in batch 3 and earlier) | `["E001", "E014"]` |
| after deduplication by event id: events | `20` |
| deduplicated events by type | `[["check_in", 14], ["no_show", 6]]` |
| deduplicated events by clinic | `[["HX-BLK", 5], ["HX-BNE", 5], ["HX-CBD", 5], ["HX-PAR", 5]]` |
| ex02 checkpoint paths differ between run 1 and run 2 | `true` |

Pending (not fixed values):

- streaming checkpoint contents, restart and exactly-once behavior, output file layout — depend on Spark Structured Streaming semantics; recorded from the run.

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
