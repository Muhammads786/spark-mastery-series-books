#!/usr/bin/env bash
# Book 2, Chapter 30, platform lab b2-ch30: checks the evidence and lists the resources, read only (draft v0.12). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch30
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
FIX="$HERE/../../fixtures/b2-ch30"
ROOT="/Volumes/b2_ch30_lab/ops/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "F5 baseline: version 1 has 16 check-ins, all that were known at the cut-off" b2_evidence f5-baseline.json
b2_check "F5 incident: 6 check-ins arrived after version 1, and the report did not change" b2_evidence f5-inject.json
b2_check "F5 recovery: both groups of late events, version 2 with 22, version 1 kept, and a repeat that changes nothing" b2_evidence f5-recover.json
b2_check "F5 negative test: the completeness control finds version 1" b2_evidence f5-negative-error.json
b2_check "F5 negative test: the run with the control failed" b2_evidence f5-negative-run.json
b2_check "F6 baseline: 12 events from three files" b2_evidence f6-baseline.json
b2_check "F6 incident: a simple restart, on a copy, stores 32 rows for 19 events" b2_evidence f6-inject.json
b2_check "F6 negative test: a stream without its checkpoint does not start" b2_evidence f6-negative-error.json
b2_check "F6 recovery: the replay read 20 lines and left 19 events, each once" b2_evidence f6-recover.json
b2_check "F6 recovery: the next file adds 3 events" b2_evidence f6-continue.json
b2_check "F6 recovery: one more run reads nothing and changes nothing" b2_evidence f6-repeat.json
b2_check "F7 baseline: input version 41 is published" b2_evidence f7-baseline.json
b2_check "F7 incident: the two runs overlapped" b2_evidence f7-overlap.json
b2_check "F7 incident: the slow run wrote last, and the table is stale" b2_evidence f7-inject.json
b2_check "F7 recovery: the job allows one run at a time" b2_evidence f7-job.json
b2_check "F7 recovery: the newest input is published, with one line in the ledger" b2_evidence f7-recover.json
b2_check "F7 negative test: two starts did not run together" b2_evidence f7-negative-overlap.json
b2_check "F7 negative test: the late run with the older input was refused" b2_evidence f7-negative-error.json
b2_check "F7 negative test: the table still has the newest input" b2_evidence f7-negative.json
b2_check "F8 baseline: four files that belong to other runs, and a complete table" b2_evidence f8-baseline.json
b2_check "F8 incident: the run ended after two of four parts" b2_evidence f8-inject.json
b2_check "F8 incident: that run is recorded as failed" b2_evidence f8-inject-run.json
b2_check "F8 incident: the next run read 256 rows instead of 170" b2_evidence f8-rerun.json
b2_check "F8 incident: the row check refused the publication" b2_evidence f8-rerun-error.json
b2_check "F8 recovery: exactly the orphaned files are removed, and two publications are equal" b2_evidence f8-recover.json
b2_check "F8 negative test: a new leftover does not reach the output" b2_evidence f8-negative.json
b2_check "F9 baseline: the report equals the front desk" b2_evidence f9-baseline.json
b2_check "F9 incident: the report is wrong" b2_evidence f9-inject.json
b2_check "F9 incident: the run is green" b2_evidence f9-inject-run.json
b2_check "F9 recovery: the report equals the front desk again, and test rows stay out" b2_evidence f9-recover.json
b2_check "F9 negative test: the quality gate stops the faulty statement" b2_evidence f9-negative-error.json
b2_check "F9 negative test: the published report is unchanged" b2_evidence f9-negative.json
b2_check "F10 baseline: the largest device has 2.5 percent of the rows" b2_evidence f10-baseline.json
b2_check "F10 incident: one device has 80.5 percent, and one partition holds all its rows" b2_evidence f10-inject.json
b2_check "F10 recovery: the largest partition is below the limit, and the results are identical" b2_evidence f10-recover.json
b2_check "F10 negative test: the control stops a job with a skewed input" b2_evidence f10-negative-error.json
b2_verify_end
