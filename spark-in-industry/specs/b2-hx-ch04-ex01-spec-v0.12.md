# b2-hx-ch04-ex01 — Package, install and run with a version check (guided)
## 1. Identity
b2-hx-ch04-ex01 · Book 2 Chapter 4 · Guided build · Verification: Colab.
## 2. Objective
Build the Book 1 healix-pipeline wheel from a clean tree, install it, run it, capture versions, compare with pins, prove Book 1 transformation files unchanged, compare outputs with Book 1, show two runs agree.
## 3. Brief
The same job gave two answers on two machines because a library version differed.
## 4. Starter intent
versions.py skeleton (capture_versions, compare_with_pins, hash_files) raising NotImplementedError; pins.txt; Book 1 package copied read-only.
## 5. Acceptance checks
R0 clean build; R1 installed from wheel; R2 versions match pins; R3 Book 1 files unchanged by SHA-256; R4 outputs equal Book 1; R5 two runs agree.
## 6. Negative cases
4a pin removed; 4b editable install (R1 FAIL); 4c changed transformation line (R3 FAIL); 4d unclean build (R0).
## 7. Expected-evidence lines
VERSION python=<v> java=<v> pyspark=<v> delta=<v|none>; WHEEL sha256=<hex>; BOOK1 FILE <path> sha256=<hex> match=yes; PINS match=<n>/<n>; OUTPUTS match Book 1; VERIFY OK.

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
| `b2-ch04/ex02/environment.json` | 9 | 152 | `6c1e31c5600d0ef2c1420fe555e623f801497ea158426d35dccb20522164ba83` |
| `b2-ch04/pins.txt` | 2 | 34 | `ea10cc25c66ba0e562ae3b3b036960e1da61eaad28456954668d53f414ecc0ab` |
| `inputs/ch31/healix-pipeline/README.md` | 39 | 2752 | `8de455d01a285eb4ac3e0795c665e2596f4b4dfb296e48efc070503ddda7a10d` |
| `inputs/ch31/healix-pipeline/conf/dev.toml` | 10 | 349 | `68df6a2e7cc7403a341f0dd08ab4060a3aabe002f53439326d64f21138f92920` |
| `inputs/ch31/healix-pipeline/conf/empty.toml` | 3 | 130 | `ee46898bafe059c8d10dc2214c3f6632615f7c506fc01973ffb3b4b1739a8821` |
| `inputs/ch31/healix-pipeline/conf/mutation.toml` | 12 | 472 | `ca6af910a450078ba74fca04ee25c9e5045d19bdd61288e6f7d6ea5599ac844b` |
| `inputs/ch31/healix-pipeline/conf/test.toml` | 12 | 467 | `659ce647c553757ff5c55cc44b0c7517d1f8577e2d7607dff3075848ec69a44c` |
| `inputs/ch31/healix-pipeline/pyproject.toml` | 18 | 376 | `c91dd1e6f9320ec818089f532a68bd77801730efe1525017af66e12f45fa283a` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/__init__.py` | 1 | 117 | `ce5a7fb6a5304a4c262956d1c52ba260fefeb81abce198946047249f07104974` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/__main__.py` | 2 | 62 | `a3af1e071618671fb984e962346737c765e995c84c99ed75d1735f7f4a39f7fd` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/cli.py` | 86 | 3681 | `1aa9accadfe143a6e60d18b0b1e777c100ce68a718723f7561ea72596fbf1d74` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/config.py` | 109 | 4608 | `452846cf65b99feb5963916627a75509c06685d0520208fa85da4250258795cc` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/contract.py` | 60 | 2634 | `d2873e40043d36ba2c139a59db4b60645e4ba485f68e829404b6489227b8f9bd` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/defaults.toml` | 7 | 260 | `351bfb9f4bdf827ac78c3733d7a393af5b99882a7b43a7c80f685fc396daaac6` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/jobs/__init__.py` | 0 | 0 | `e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/jobs/hourly.py` | 31 | 1525 | `7d79065776119413eb37dbd0bbcc2a6978f9ef0156bada2b2d430f314c6aa705` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/manifest.py` | 24 | 1022 | `3f481f1d17e10b2eb566be735a5900b818f2ef114b3f31a9dbfc3c8cb35249af` |
| `inputs/ch31/healix-pipeline/src/healix_pipeline/transforms.py` | 24 | 1299 | `e180eb7acd14768c58a97a2ab69597ff9ff6eb67c68c160e3c39a4ff30d16d1a` |

Expected values derived twice (plain Python and SQLite); the two agree:

| Expected value | Value |
|---|---|
| Book 1 healix-pipeline file README.md sha256 | `"8de455d01a285eb4ac3e0795c665e2596f4b4dfb296e48efc070503ddda7a10d"` |
| Book 1 healix-pipeline file conf/dev.toml sha256 | `"68df6a2e7cc7403a341f0dd08ab4060a3aabe002f53439326d64f21138f92920"` |
| Book 1 healix-pipeline file conf/empty.toml sha256 | `"ee46898bafe059c8d10dc2214c3f6632615f7c506fc01973ffb3b4b1739a8821"` |
| Book 1 healix-pipeline file conf/mutation.toml sha256 | `"ca6af910a450078ba74fca04ee25c9e5045d19bdd61288e6f7d6ea5599ac844b"` |
| Book 1 healix-pipeline file conf/test.toml sha256 | `"659ce647c553757ff5c55cc44b0c7517d1f8577e2d7607dff3075848ec69a44c"` |
| Book 1 healix-pipeline file pyproject.toml sha256 | `"c91dd1e6f9320ec818089f532a68bd77801730efe1525017af66e12f45fa283a"` |
| Book 1 healix-pipeline file src/healix_pipeline/__init__.py sha256 | `"ce5a7fb6a5304a4c262956d1c52ba260fefeb81abce198946047249f07104974"` |
| Book 1 healix-pipeline file src/healix_pipeline/__main__.py sha256 | `"a3af1e071618671fb984e962346737c765e995c84c99ed75d1735f7f4a39f7fd"` |
| Book 1 healix-pipeline file src/healix_pipeline/cli.py sha256 | `"1aa9accadfe143a6e60d18b0b1e777c100ce68a718723f7561ea72596fbf1d74"` |
| Book 1 healix-pipeline file src/healix_pipeline/config.py sha256 | `"452846cf65b99feb5963916627a75509c06685d0520208fa85da4250258795cc"` |
| Book 1 healix-pipeline file src/healix_pipeline/contract.py sha256 | `"d2873e40043d36ba2c139a59db4b60645e4ba485f68e829404b6489227b8f9bd"` |
| Book 1 healix-pipeline file src/healix_pipeline/defaults.toml sha256 | `"351bfb9f4bdf827ac78c3733d7a393af5b99882a7b43a7c80f685fc396daaac6"` |
| Book 1 healix-pipeline file src/healix_pipeline/jobs/__init__.py sha256 | `"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"` |
| Book 1 healix-pipeline file src/healix_pipeline/jobs/hourly.py sha256 | `"7d79065776119413eb37dbd0bbcc2a6978f9ef0156bada2b2d430f314c6aa705"` |
| Book 1 healix-pipeline file src/healix_pipeline/manifest.py sha256 | `"3f481f1d17e10b2eb566be735a5900b818f2ef114b3f31a9dbfc3c8cb35249af"` |
| Book 1 healix-pipeline file src/healix_pipeline/transforms.py sha256 | `"e180eb7acd14768c58a97a2ab69597ff9ff6eb67c68c160e3c39a4ff30d16d1a"` |
| pins | `{"delta-spark": "4.3.1", "pyspark": "4.1.1"}` |
| ex02 unpinned dependency differs | `true` |

Values that come from running the Spark jobs themselves (expected outputs, listings and SHA-256 values of Spark-written files) are recorded from the team's Colab runs.
