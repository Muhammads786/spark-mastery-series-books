# Healix hourly job: testing note (Chapter 32)

## The answer first

One command runs the suite against the installed wheel, from the workspace root:

```bash
.venv/bin/python -m pytest -c labs/ch32/pytest.ini labs/ch32/tests
```

- `test_cli.py` (T01-T03): `cli.main` refuses a bad setting and a missing conf folder with exit 2, and `--check-config` prints the resolved configuration.
- `test_config.py` (T04-T18): every configuration layer in its place (scenarios a-e), the refusals of Section 32.3, clinic normalisation and an ignored shell environment, with the environment passed explicitly.
- `test_contract.py` (T19-T20): the contract on hand-made lines: a consistent redelivery passes, a conflicting one is named.
- `test_job.py` (T21-T22): the job end to end into `tmp_path`: rows, totals per hour and clinic, and the manifest SHA-256 for b and c.
- `test_manifest.py` (T23-T24): the manifest's canonical bytes.
- `test_transforms.py` (T25-T28): `first_delivery` and `hourly_counts` on hand-made rows with aware UTC times.

## What a passing run looks like

The header line names the installed wheel: `healix-pipeline 0.31.0 from …/site-packages/healix_pipeline` (on Colab, `dist-packages`). Then `collected 28 items` and `28 passed`. The verifier (T1) compares the 28 test IDs, not only the count: a renamed or uncollected file still "passes" with fewer tests.

## What the suite would catch

| Defect | What is wrong | Tests that fail |
|---|---|---|
| m1 | `first_delivery` keeps the latest delivery | T25 only: scenario b's table, totals and manifest do not change |
| m2 | `hourly_counts` labels windows in UTC | T21, T26, T27 |
| m3 | the environment applied after `--set` | T07 (d) |
| m4 | `clinics` kept as given | T07 (d), T17 |
| m5 | `shuffle_partitions` not checked | T01, T15 (k7) |
| m6 | the manifest with default JSON separators | T21, T22, T23, T24 |

m1 is the defect no whole-result check can see; only T25, which compares the kept copy's time, catches it.

## How to run part of it

- `-m "not spark"`: the 22 tests that need no Spark session (`22 passed, 6 deselected`).
- One file: `… labs/ch32/tests/test_config.py`; one test: `… labs/ch32/tests/test_job.py::test_run_c`.
- A partial run says nothing about the tests it did not run. `-x` stops at the first failure: use it to look at one failure, never to judge the suite.

## Rules for a new test

- Hand-made rows with aware UTC times (`…Z`, made aware in UTC); never naive datetimes.
- Compare multisets of rows and Spark-formatted text (`hour_local`), not collected timestamps.
- Write only under `tmp_path`; never under `output/`.
- Pass `environ` explicitly, or clear every `HEALIX_` name with `monkeypatch` first.
- Add the test to the register (its ID) and to the defect table it belongs to.
