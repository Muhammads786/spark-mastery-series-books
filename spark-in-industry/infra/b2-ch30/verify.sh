#!/usr/bin/env bash
# Book 2, Chapter 30, platform lab b2-ch30: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch30
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
ROOT="/Volumes/b2_ch30_lab/lake/files"
EVENTS="$HERE/../../fixtures/b2-ch17"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "F6: the first run read and stored 20 events" b2_evidence stream-1.json
b2_check "F6: without its checkpoint the stream read all 20 again and stored no event twice" b2_evidence stream-2.json
b2_check "F6: the restarted stream is a new query" b2_evidence checkpoint.json
b2_check "F7: the two runs did not overlap" b2_evidence overlap.json
b2_check "F7: the job allows one run at a time" b2_evidence overlap-job.json
b2_check "F8: two leftover parts were found, and none remains" b2_evidence leftovers.json
b2_verify_end
