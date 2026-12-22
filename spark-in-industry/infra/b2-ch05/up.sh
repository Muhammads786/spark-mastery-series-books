#!/usr/bin/env bash
# Book 2, Chapter 5, platform lab b2-ch05: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch05
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch05_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_warehouses || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch05_lab lake
for s in silver gold; do databricks schemas create "$s" b2_ch05_lab >/dev/null; b2_made "schema b2_ch05_lab.$s"; done
b2_dbx_zones "$ROOT"
b2_dbx_inputs "$ROOT/landing"
WH="$(databricks warehouses create --name b2-ch05-sql --cluster-size 2X-Small --auto-stop-mins 10 --max-num-clusters 1 --no-wait --output json | jq -er .id)" || b2_die "warehouse not created"
b2_made "warehouse $WH b2-ch05-sql"
b2_dbx_upload healix_job.py
b2_dbx_job job.json
b2_up_end
