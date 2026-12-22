#!/usr/bin/env bash
# Book 2, Chapter 7, platform lab b2-ch07: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
BUDGET="$(awk '$1 == "budget" { print $2 }' "$STATE/created.txt")"
databricks account budgets get "$BUDGET" --profile "$B2_ACCOUNT_PROFILE" --output json > "$STATE/budget-raw.json"
jq '(.budget // .) | {display_name, threshold: (.alert_configurations[0].quantity_threshold | tonumber), period: .alert_configurations[0].time_period, tag: .filter.tags[0]}' "$STATE/budget-raw.json" > "$STATE/evidence/budget.json"
b2_dbx_run b2-ch07-tagged-job run.json
databricks jobs get "$(b2_job_id b2-ch07-tagged-job)" --output json > "$STATE/evidence/job.json"
b2_lab_end
