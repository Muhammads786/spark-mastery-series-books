# Book 2 draft v0.13: Databricks live-run ledger (Chapters 1–18)

26 December 2026 (Australia/Sydney). Built only from the master-run report ZIPs in Google Drive `05-Publishing/Book2-Live-Run-Logs` (folder `1jxjJXVFt4JQMrSb8voO60sTyvj0KsACz`), downloaded to `/workspace/tmp/b2-dbx-logs/`. Every value below is copied from `SUMMARY.md`, `summary.csv`, `verify.log` or `down.log` of the named report. Times are the run timestamps as recorded (+11:00, AEDT).

## The 15 Databricks labs in Chapters 1–18 that ran on the Free Edition workspace

| Lab | Report ZIP | Run started | up | lab | verify | down | Total | Report status | verify.sh result | down.sh result | Evidence files |
|---|---|---|---:|---:|---:|---:|---:|---|---|---|---:|
| b2-ch01 | `b2-databricks-report-20261223-190902.zip` | 23 Dec 2026 7:09:10 PM AEDT | 0 | 0 | 0 | 0 | 0m 51s (51 s) | PASS | VERIFY PASSED for b2-ch01: 2 of 2 checks | TEARDOWN PASSED for b2-ch01 | 54 |
| b2-ch02 | `b2-databricks-report-20261223-195545.zip` | 23 Dec 2026 7:55:47 PM AEDT | 0 | 0 | 0 | 0 | 2m 26s (146 s) | PASS | VERIFY PASSED for b2-ch02: 4 of 4 checks | TEARDOWN PASSED for b2-ch02 | 39 |
| b2-ch03 | `b2-databricks-report-20261223-212329.zip` | 23 Dec 2026 9:23:34 PM AEDT | 0 | 0 | 0 | 0 | 2m 12s (132 s) | PASS | VERIFY PASSED for b2-ch03: 2 of 2 checks | TEARDOWN PASSED for b2-ch03 | 26 |
| b2-ch05 | `b2-databricks-report-20261224-081308.zip` | 24 Dec 2026 8:13:14 AM AEDT | 0 | 0 | 0 | 0 | 2m 34s (154 s) | PASS | VERIFY PASSED for b2-ch05: 5 of 5 checks | TEARDOWN PASSED for b2-ch05 | 34 |
| b2-ch06 | `b2-databricks-report-20261223-212329.zip` | 23 Dec 2026 9:23:34 PM AEDT | 0 | 0 | 0 | 0 | 2m 13s (133 s) | PASS | VERIFY PASSED for b2-ch06: 4 of 4 checks | TEARDOWN PASSED for b2-ch06 | 22 |
| b2-ch07 | `b2-databricks-report-20261224-065302.zip` | 24 Dec 2026 6:53:06 AM AEDT | 0 | 0 | 0 | 2 | 1m 59s (119 s) | FAIL | VERIFY PASSED for b2-ch07: 3 of 3 checks | TEARDOWN REFUSED for b2-ch07 | 18 |
| b2-ch08 | `b2-databricks-report-20261224-081308.zip` | 24 Dec 2026 8:13:14 AM AEDT | 0 | 0 | 0 | 0 | 1m 46s (106 s) | PASS | VERIFY PASSED for b2-ch08: 3 of 3 checks | TEARDOWN PASSED for b2-ch08 | 57 |
| b2-ch09 | `b2-databricks-report-20261223-212329.zip` | 23 Dec 2026 9:23:34 PM AEDT | 0 | 0 | 0 | 0 | 2m 57s (177 s) | PASS | VERIFY PASSED for b2-ch09: 2 of 2 checks | TEARDOWN PASSED for b2-ch09 | 18 |
| b2-ch10 | `b2-databricks-report-20261223-212329.zip` | 23 Dec 2026 9:23:34 PM AEDT | 0 | 0 | 0 | 0 | 3m 47s (227 s) | PASS | VERIFY PASSED for b2-ch10: 4 of 4 checks | TEARDOWN PASSED for b2-ch10 | 28 |
| b2-ch11 | `b2-databricks-report-20261223-212329.zip` | 23 Dec 2026 9:23:34 PM AEDT | 0 | 0 | 0 | 0 | 2m 20s (140 s) | PASS | VERIFY PASSED for b2-ch11: 2 of 2 checks | TEARDOWN PASSED for b2-ch11 | 18 |
| b2-ch12 | `b2-databricks-report-20261223-212329.zip` | 23 Dec 2026 9:23:34 PM AEDT | 0 | 0 | 0 | 0 | 1m 26s (86 s) | PASS | VERIFY PASSED for b2-ch12: 2 of 2 checks | TEARDOWN PASSED for b2-ch12 | 18 |
| b2-ch13 | `b2-databricks-report-20261223-212329.zip` | 23 Dec 2026 9:23:34 PM AEDT | 0 | 0 | 0 | 0 | 3m 31s (211 s) | PASS | VERIFY PASSED for b2-ch13: 4 of 4 checks | TEARDOWN PASSED for b2-ch13 | 24 |
| b2-ch14 | `b2-databricks-report-20261226-073530.zip` | 26 Dec 2026 7:35:33 AM AEDT | 0 | 0 | 0 | 0 | 4m 05s (245 s) | PASS | VERIFY PASSED for b2-ch14: 6 of 6 checks | TEARDOWN PASSED for b2-ch14 | 79 |
| b2-ch17 | `b2-databricks-report-20261224-213818.zip` | 24 Dec 2026 9:38:24 PM AEDT | 0 | 0 | 0 | 0 | 5m 02s (302 s) | PASS | VERIFY PASSED for b2-ch17: 5 of 5 checks | TEARDOWN PASSED for b2-ch17 | 133 |
| b2-ch18 | `b2-databricks-report-20261224-065302.zip` | 24 Dec 2026 6:53:06 AM AEDT | 0 | 0 | 0 | 2 | 3m 15s (195 s) | FAIL | VERIFY PASSED for b2-ch18: 5 of 5 checks | TEARDOWN REFUSED for b2-ch18 | 25 |

**Reading of the ledger.** 13 labs (b2-ch01, b2-ch02, b2-ch03, b2-ch05, b2-ch06, b2-ch08, b2-ch09, b2-ch10, b2-ch11, b2-ch12, b2-ch13, b2-ch14, b2-ch17) have report status **PASS**: all four scripts returned 0, `verify.sh` passed every check, and `down.sh` printed `TEARDOWN PASSED`. 2 labs, **b2-ch07 and b2-ch18**, passed `up.sh`, `lab.sh` and `verify.sh` (3 of 3 and 5 of 5 checks) in `b2-databricks-report-20261224-065302`, but `down.sh` returned exit code 2 with `TEARDOWN REFUSED` because the recorded target in `target.txt` did not match the current target (the workspace ID was printed as a multi-line JSON value by the earlier workspace_id bug). The report status of both is **FAIL** (`down.sh failed (check workspace for leftover resources!)`), and no later run of either lab is recorded. They are counted among the 15 Databricks labs that completed their lab and verify steps, but their cleanup is **not proven** by a recorded run. The `lib/b2lab.sh` fix for the multi-line `target.txt` is in v0.13, but it has not been shown by a new run of b2-ch07 or b2-ch18.

## Databricks labs without a passing recorded run

| Lab | Last recorded attempt | Result | Recorded reason |
|---|---|---|---|
| b2-ch04 | `b2-databricks-report-20261224-081308.zip`, 24 Dec 2026 8:13:14 AM AEDT | up.sh failed (exit 3) | `Error: Only serverless compute is supported in the workspace.` (the lab uses classic compute with a pinned runtime) |
| b2-ch15 | `b2-databricks-report-20261224-081308.zip`, 24 Dec 2026 8:13:14 AM AEDT | up.sh failed (exit 3) | `gh` was not logged in: `To get started with GitHub CLI, please run:  gh auth login` |
| b2-ch16 | `b2-databricks-report-20261224-081308.zip`, 24 Dec 2026 8:13:14 AM AEDT | up.sh failed (exit 3) | `Error: cannot create sql endpoint: failed creating warehouse: You've hit the limit for warehouses for free usage.` |
| b2-ch28, b2-ch29, b2-ch30 | none | not run | The incident labs were not part of the Databricks master runs recorded so far. |

## Other platforms

AWS (Chapters 19–21), Azure (Chapters 22–24) and Google Cloud (Chapters 25–27) platform labs have no recorded live run. Their slots stay marked as pending. Colab runs are not recorded either.

## Report ZIPs used

| Report ZIP | SHA-256 |
|---|---|
| `b2-databricks-report-20261223-190902.zip` | `05124c6303287a01fe13c7a0b2adc27bacf85661684223d6754ee71139dcac34` |
| `b2-databricks-report-20261223-195545.zip` | `98aac7ffdd07b665922370e2a0c43af17dbc4c5622d1057b68cfaa55fb0d5a20` |
| `b2-databricks-report-20261223-212329.zip` | `dba7505c7739635c3e9a45d97f25be1b48b2ff8a3d3756f7fa776c481a98a290` |
| `b2-databricks-report-20261224-065302.zip` | `865c8f691be57382eaa7441e683b8af06c7fc883b756deae4a98894015cfdea0` |
| `b2-databricks-report-20261224-081308.zip` | `34a0e936145de3294c936da09d02d4385eb1fa10a9db156c85725e719c0fe9ef` |
| `b2-databricks-report-20261224-213818.zip` | `cb3026d49cc7e6c617823f44b7dd6d2e7a054197d75a73d39bf864a49ebdc7a1` |
| `b2-databricks-report-20261226-073530.zip` | `096f6e3a98b157db5ac787590e8fb79ac3f74091ffed7ae0852dfc2d636bd771` |
