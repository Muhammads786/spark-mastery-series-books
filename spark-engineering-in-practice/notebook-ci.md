# Book 1 notebook validation (GitHub Actions)

Actions → **Book 1 Notebook Validation** → **Run workflow** → branch main.
Pull requests that touch `spark-engineering-in-practice/**`, `scripts/book1_notebook_ci.py`, or `.github/workflows/book1-notebook-*.yml` run the **full** suite automatically.
- **smoke** (default for manual dispatch): setup-check and ch02.
- **single**: enter setup-check or ch02–ch34 in chapter; useful for targeted regression and long ch22.
- **full**: setup-check, ch02–ch34 in strict order, then rerun ch21, ch27, ch31, ch32, ch33 and ch34 (40 runs).
- Each run gets its own Ubuntu 24.04 hosted VM, Python 3.13, Java 21, a fresh kernel and an empty book workspace. Notebook setup cells install their own Spark/Delta/pytest/browser pins unchanged. PyArrow 19.0.1 is installed for content digests. This is not managed Google Colab and is not a substitute for the separate managed-Colab release gate.
- Full suite can take many hours; each notebook receives a 330-minute execution-step budget, with a 360-minute job limit. Ordinary notebook failures do not stop the remaining jobs. Hard job cancellation or setup failures can prevent individual artifact upload; consolidation marks missing expected runs incomplete. Start with smoke.
- Download **book1-consolidated-evidence** from the workflow's Artifacts section. It contains summary.csv, summary.json, summary.txt, combined.log, and ordered run directories with cell logs, executed notebooks, environment records, source SHA-256 and native author-created evidence ZIPs when available. Individual artifacts are retained 90 days.
- PASS requires notebook execution plus the notebook's own final expectation tally with zero mismatches, at least one asserted expectation met, and a native evidence ZIP. This intentionally does not treat planted negative tests as failures simply because they print FAIL. MISMATCH means expectation discrepancies; ERROR means an unhandled execution error; INCOMPLETE means evidence/tally/job missing. Domain comparisons and evidence ZIP content still need reviewer inspection.
- Use a new workflow dispatch for a clean suite; do not mix artifacts across separate workflow runs. The repo is public: use only synthetic teaching data, and check outputs before sharing. No secrets or Drive mounts are configured.
- Manual `workflow_dispatch` still supports smoke, single, and full. Pull requests that change Book 1 notebooks or this CI run the full suite.
