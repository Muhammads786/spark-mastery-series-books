#!/usr/bin/env bash
# Book 2, Chapter 10, platform lab b2-ch10: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch10
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch10_dev/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_up_begin
for env in dev prod; do
  b2_dbx_catalog "b2_ch10_$env" lake
  for s in silver restricted; do databricks schemas create "$s" "b2_ch10_$env" >/dev/null; b2_made "schema b2_ch10_$env.$s"; done
done
databricks fs mkdir "dbfs:$ROOT/landing"
b2_dbx_inputs "$ROOT/landing"
b2_dbx_sp b2-ch10-dev-sp
b2_dbx_grant add catalog b2_ch10_dev "$SP_APP" USE_CATALOG
b2_dbx_grant add schema b2_ch10_dev.silver "$SP_APP" USE_SCHEMA SELECT MODIFY
b2_dbx_grant add schema b2_ch10_dev.lake "$SP_APP" USE_SCHEMA READ_VOLUME WRITE_VOLUME
b2_dbx_upload setup_tables.py probe.py
b2_dbx_job setup-job.json
b2_dbx_job job.json "s/__SP_APPLICATION_ID__/$SP_APP/g"
b2_up_end
