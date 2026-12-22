#!/usr/bin/env bash
# Book 2, Chapter 5, platform lab b2-ch05: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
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

b2_verify_begin
b2_check "the job run ended with SUCCESS" b2_evidence run.json
b2_check "both tables exist with 171 and 4 rows, and the pack equals Book 1's" b2_evidence pack.json
b2_check "a SQL warehouse reads the same table and counts the statuses" b2_evidence status-counts.json
b2_check "the table's history starts with its creation" b2_evidence history.json
b2_check "the table's details were read from the catalog" b2_evidence details.json
b2_verify_end
