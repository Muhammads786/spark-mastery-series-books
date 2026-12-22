#!/usr/bin/env bash
# Book 2, Chapter 11, platform lab b2-ch11: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch11
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch11_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch11_lab lake
for s in silver governance; do databricks schemas create "$s" b2_ch11_lab >/dev/null; b2_made "schema b2_ch11_lab.$s"; done
databricks fs mkdir "dbfs:$ROOT/landing"
b2_dbx_inputs "$ROOT/landing"
b2_dbx_upload governance.py
b2_dbx_job job.json
b2_up_end
