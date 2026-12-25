# b2-hx-ch12-ex02 — The deleted appointment that came back (independent break-fix)
## 1. Identity
b2-hx-ch12-ex02 · Book 2 Chapter 12 · Independent break-fix · Verification: Colab with Delta Lake MERGE; platform lab on Databricks, pending real platform run.
## 2. Objective
Changes applied in file order revived a deleted appointment. Diagnose it from the appointment's changes and their sequences, fix the ordering and guards, and prove X2–X5.
## 3. Brief
The booking system used to send a full extract every night. It now sends a **change feed**: one file per night with only the appointments that changed, each line carrying an operation code. Some appointments are deleted, for example duplicates created by mistake. After the first week, Lena noticed an appointment that had been deleted on Tuesday and appeared again on Thursday. "Did someone restore it?" Nobody had.
## 4. Starter intent
Starter includes the faulty copy: ex02 apply copy — An apply that orders changes by file order. The fault is present before the learner starts, and the learner diagnoses it from the records, not from a description of the fix.
## 5. Expected starter behavior (design intent)
The starter shows the fault described in the brief; the diagnosis follows the chapter walkthrough: For b2-hx-ch12-ex02, find the revived appointment in the table. List all its changes across the feed, with sequence and operation. Put them in sequence order, and find the latest: a delete. Then look at how the apply ordered changes. If it used file order, and a late older update came after the delete in file order, that is the cause. The fix orders and guards by sequence.
## 6. Acceptance
The starter reproduces the fault; the diagnosis names the cause and the record that shows it; the fixed run passes the relevant checks (X0, X1, X2, X3, X4, X5); no check is weakened to make it pass.
## 7. Expected-evidence lines
STARTER <failing check> FAIL; DIAGNOSIS <cause> shown by <record>; fixed: X0 PASS; X1 PASS; X2 PASS; X3 PASS; X4 PASS; X5 PASS; VERIFY OK
## Environment and evidence
- Official test environment for the core Spark code: Google Colab opened from GitHub (folder spark-in-industry/ in https://github.com/Muhammads786/spark-mastery-series-books; the platform labs are there, the notebooks are not yet), Book 1 pins: Python 3.13, Java 21, PySpark 4.1.1, local[2] (delta-spark 4.3.1 where Delta is used).
- The coding companion stages the starter, solution, fixtures and checks with static checks only, and runs nothing. The team runs the notebook and returns: the executed notebook, the environment capture, exit codes, VERIFY lines, output files with SHA-256, SHA256SUMS and MANIFEST.md. No timing claims.
- Expected values are fixed before coding and derived twice (plain Python and SQLite). Specification values below are design intent, not executed results.
- Platform lab (CDC on Databricks): a real lab on the author's registered accounts (Databricks; AWS, Azure and GCP where relevant), pending real platform run. Workbook screenshots [SCREENSHOT: b2-hx-ch12 platform run, …, pending real run] and [PLATFORM OUTPUT: pending real run] stay marked pending until then; no platform result is presented as verified.
- Status: draft specification v0.12. The exercise, the fixtures and the expected values are unchanged since v0.9. Staging waits for the decisions listed in STAGING-READINESS-v0.12.md. No code written or run.

## Fixtures and expected values (v0.12, unchanged since v0.9)

Fixture files for this chapter, recorded with lines, bytes and SHA-256 (the same record is in the chapter and in FIXTURES-AND-DERIVATIONS-v0.12.md):

| File | Lines (data lines for CSV) | Bytes | SHA-256 |
|---|---|---|---|
| `b2-ch12/changes-night-1.csv` | 4 | 162 | `5b801ddde8ad92a321989f044c8e144c37d9c33259d721b022f8583a0bbd61f4` |
| `b2-ch12/changes-night-2.csv` | 4 | 167 | `7ed2d0432efed4ff854ee564d590f84c4a4ad0042606b80c2cff7b8232fbf400` |
| `b2-ch12/changes-night-3.csv` | 4 | 165 | `044f7f81f971f0b61bf28eabb586387a5254530b08e4ab6a4ea30a57a26feee9` |
| `b2-ch12/ex02/apply-order.json` | 4 | 87 | `04542d9ca6959e84621989262c511fda7b82cd00626b017ef56822e243bf46ce` |
| `b2-ch12/initial-appointments.csv` | 12 | 352 | `ad57341ef53bed0ca89f367bb25e2a6b06abc29fcb1199592c9eebba2edee122` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| initial table: rows | `12` |
| after night 1: live rows | `12` |
| after night 1: changes by op I/U/D | `[1, 2, 1]` |
| after night 1: live state (id, clinic, status, seq) | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "attended", 202], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "cancelled", 203], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "booked", 107], ["A12-008", "HX-BLK", "booked", 108], ["A12-009", "HX-BNE", "booked", 109], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "booked", 201]]` |
| after night 1: deleted rows kept marked | `["A12-003"]` |
| after night 2: live rows | `13` |
| after night 2: changes by op I/U/D | `[1, 3, 0]` |
| after night 2: live state (id, clinic, status, seq) | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "did_not_attend", 206], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "cancelled", 203], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "attended", 207], ["A12-008", "HX-BLK", "booked", 108], ["A12-009", "HX-BNE", "booked", 109], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "attended", 208], ["A12-014", "HX-CBD", "booked", 205]]` |
| after night 2: deleted rows kept marked | `["A12-003"]` |
| after night 3: live rows | `13` |
| after night 3: changes by op I/U/D | `[1, 2, 1]` |
| after night 3: live state (id, clinic, status, seq) | `[["A12-001", "HX-BNE", "booked", 101], ["A12-002", "HX-CBD", "did_not_attend", 206], ["A12-004", "HX-BLK", "booked", 104], ["A12-005", "HX-BNE", "attended", 209], ["A12-006", "HX-CBD", "booked", 106], ["A12-007", "HX-PAR", "attended", 207], ["A12-008", "HX-BLK", "booked", 108], ["A12-010", "HX-CBD", "booked", 110], ["A12-011", "HX-PAR", "booked", 111], ["A12-012", "HX-BLK", "booked", 112], ["A12-013", "HX-BLK", "attended", 208], ["A12-014", "HX-CBD", "booked", 205], ["A12-015", "HX-PAR", "booked", 211]]` |
| after night 3: deleted rows kept marked | `["A12-003", "A12-009"]` |
| replay of night 3 changes nothing | `true` |
| late older change (A12-007 seq 200) not applied: A12-007 state | `[["A12-007", "HX-PAR", "attended", 207]]` |
| ex02 (file order, no guard): A12-007 state (id, clinic, status, seq) and deleted flag | `[[["A12-007", "HX-PAR", "rescheduled", 200]], false]` |
| ex02 A12-007 differs from guarded result | `true` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
