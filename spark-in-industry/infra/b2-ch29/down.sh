#!/usr/bin/env bash
# Book 2, Chapter 29, platform lab b2-ch29: removes the lab's resources and proves that none is left (draft v0.12). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch29
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
FIX="$HERE/../../fixtures/b2-ch29"
IN="/Volumes/b2_ch29_prod/bronze/files"; SILVER="/Volumes/b2_ch29_prod/silver/files"
PROD="/Volumes/b2_ch29_prod/gold/files"; DEV="/Volumes/b2_ch29_dev/gold/files"; DATA="/Volumes/b2_ch29_data/lab/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_down_begin
b2_snapshot
b2_each job databricks jobs delete
b2_each warehouse databricks warehouses delete
b2_each service-principal b2_dbx_delete_sp
b2_each catalog databricks catalogs delete --force
b2_each workspace-folder databricks workspace delete --recursive
b2_teardown_check
