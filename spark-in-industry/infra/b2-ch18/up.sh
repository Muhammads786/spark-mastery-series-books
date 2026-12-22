#!/usr/bin/env bash
# Book 2, Chapter 18, platform lab b2-ch18: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch18
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch18_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
: "${B2_ALERT_EMAIL:?set B2_ALERT_EMAIL to the address that receives the failure notification}"
b2_dbx_catalog b2_ch18_lab lake
b2_dbx_zones "$ROOT"
b2_dbx_inputs "$ROOT/landing"
b2_dbx_upload healix_job.py
b2_dbx_job job.json "s/__ALERT_EMAIL__/$B2_ALERT_EMAIL/g"
b2_up_end
