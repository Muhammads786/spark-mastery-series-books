#!/usr/bin/env bash
# Book 2, Chapter 29, platform lab b2-ch29: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch29
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
IN="/Volumes/b2_ch29_prod/bronze/files"; OUT="/Volumes/b2_ch29_prod/gold/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch29_prod bronze gold
b2_dbx_catalog b2_ch29_dev bronze gold
databricks fs mkdir "dbfs:$IN/2026-03-30"
b2_dbx_inputs "$IN/2026-03-30"
b2_dbx_sp b2-ch29-job-sp
b2_dbx_grant add catalog b2_ch29_prod "$SP_APP" USE_CATALOG
b2_dbx_grant add schema b2_ch29_prod.bronze "$SP_APP" USE_SCHEMA READ_VOLUME
b2_dbx_grant add schema b2_ch29_prod.gold "$SP_APP" USE_SCHEMA READ_VOLUME WRITE_VOLUME
b2_dbx_upload healix_job.py
b2_dbx_job job.json "s/__SP_APPLICATION_ID__/$SP_APP/g"
b2_up_end
