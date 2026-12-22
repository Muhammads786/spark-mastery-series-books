#!/usr/bin/env bash
# Book 2, Chapter 7, platform lab b2-ch07: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
: "${B2_ALERT_EMAIL:?set B2_ALERT_EMAIL to the address that receives the budget alert}"
sed "s/__ALERT_EMAIL__/$B2_ALERT_EMAIL/g" "$HERE/budget.json" > "$STATE/budget-request.json"
BUDGET="$(databricks account budgets create --profile "$B2_ACCOUNT_PROFILE" --json "@$STATE/budget-request.json" --output json | jq -er '.budget.budget_configuration_id // .budget_configuration_id')" || b2_die "budget not created"
b2_made "budget $BUDGET b2-ch07-budget"
b2_dbx_catalog b2_ch07_lab lake
b2_dbx_zones "$ROOT"
b2_dbx_inputs "$ROOT/landing"
b2_dbx_upload healix_job.py
b2_dbx_job job.json
b2_up_end
