#!/usr/bin/env bash
# Book 2, Chapter 12, platform lab b2-ch12: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch12
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
ROOT="/Volumes/b2_ch12_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch12_lab lake
databricks schemas create silver b2_ch12_lab >/dev/null; b2_made "schema b2_ch12_lab.silver"
databricks fs mkdir "dbfs:$ROOT/landing"
for f in initial-appointments changes-night-1 changes-night-2 changes-night-3; do databricks fs cp "$HERE/../../fixtures/b2-ch12/$f.csv" "dbfs:$ROOT/landing/$f.csv"; done
b2_dbx_upload cdc_merge.py
b2_dbx_job job.json
b2_up_end
