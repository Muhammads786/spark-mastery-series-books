#!/usr/bin/env bash
# Book 2, Chapter 5, platform lab b2-ch05: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
WH="$(cat "$STATE/warehouse-id" 2>/dev/null || awk '$1 == "warehouse" || $1 == "warehouse-reused" { print $2 }' "$STATE/created.txt")"
[ -n "$WH" ] || b2_die "no warehouse id recorded by up.sh"
b2_dbx_run b2-ch05-tables run.json
b2_dbx_fetch "$ROOT/evidence/pack" pack.json
b2_dbx_sql "$WH" status-counts.json "SELECT status, count(*) AS n FROM b2_ch05_lab.silver.appointments GROUP BY status ORDER BY status"
b2_dbx_sql "$WH" details.json "DESCRIBE TABLE EXTENDED b2_ch05_lab.silver.appointments AS JSON"
b2_dbx_sql "$WH" history.json "SELECT version, operation FROM (DESCRIBE HISTORY b2_ch05_lab.silver.appointments) ORDER BY version"
b2_lab_end
