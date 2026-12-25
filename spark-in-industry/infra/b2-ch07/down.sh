#!/usr/bin/env bash
# Book 2, Chapter 7, platform lab b2-ch07: removes the lab's resources and proves that none is left (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch07
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch07_lab/lake/files"
: "${B2_ACCOUNT_PROFILE:?set B2_ACCOUNT_PROFILE to an account-level Databricks CLI profile}"
budgets() { b2_list budget '(if type == "array" then . else .budgets end) // [] | .[] | select((.display_name // "") | startswith("b2-ch07")) | "\(.budget_configuration_id) \(.display_name)"' databricks account budgets list --profile "$B2_ACCOUNT_PROFILE" --output json; }
delete_budget() { databricks account budgets delete "$1" --profile "$B2_ACCOUNT_PROFILE"; }
list_lab_resources() {
  budgets || return 1
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_down_begin
b2_snapshot
b2_each job databricks jobs delete
b2_each warehouse databricks warehouses delete
b2_each service-principal b2_dbx_delete_sp
b2_each catalog databricks catalogs delete --force
b2_each workspace-folder databricks workspace delete --recursive
b2_each budget delete_budget
b2_teardown_check
