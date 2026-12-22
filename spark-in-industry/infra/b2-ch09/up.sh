#!/usr/bin/env bash
# Book 2, Chapter 9, platform lab b2-ch09: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch09
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch09_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch09_lab lake
databricks schemas create silver b2_ch09_lab >/dev/null; b2_made "schema b2_ch09_lab.silver"
databricks fs cp "$HERE/../../fixtures/b2-ch09/nightly-loads.csv" "dbfs:$ROOT/nightly-loads.csv"
b2_dbx_upload delta_maintenance.py
b2_dbx_job job.json
b2_up_end
