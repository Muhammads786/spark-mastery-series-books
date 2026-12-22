#!/usr/bin/env bash
# Book 2, Chapter 28, platform lab b2-ch28: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch28
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch28_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch28_lab lake
for d in landing/2026-03-30 landing/2026-03-30-late; do databricks fs mkdir "dbfs:$ROOT/$d"; done
# The incident: the job's folder has the clinic list and no extract, because the extracts arrived in the other folder.
databricks fs cp "$INPUTS/facilities.csv" "dbfs:$ROOT/landing/2026-03-30/facilities.csv"
b2_dbx_inputs "$ROOT/landing/2026-03-30-late"
b2_dbx_upload healix_job.py
b2_dbx_job job.json
b2_up_end
