#!/usr/bin/env bash
# Book 2, Chapter 16, platform lab b2-ch16: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch16
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks terraform jq python3
TF_IN_AUTOMATION=1; export TF_IN_AUTOMATION
TF=(terraform "-chdir=$HERE")
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_warehouses || return 1
  b2_dbx_sps || return 1
}

b2_verify_begin
b2_check "the plan created 2 catalogs, 2 schemas, 2 tables, 2 service principals and 1 warehouse, and changed nothing else" b2_evidence plan.json
b2_check "the four planned grants g1 to g4 are in force, and the dev identity has none on prod" b2_evidence grants.json
b2_check "a second plan finds no difference" b2_evidence second-plan.json
b2_verify_end
