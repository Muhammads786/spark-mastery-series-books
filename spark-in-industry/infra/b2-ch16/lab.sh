#!/usr/bin/env bash
# Book 2, Chapter 16, platform lab b2-ch16: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
jq '{create: ([.resource_changes[] | select(.change.actions == ["create"]) | .type] | group_by(.) | map({key: .[0], value: length}) | from_entries), other_actions: ([.resource_changes[] | select(.change.actions != ["create"])] | length)}' "$STATE/plan-full.json" > "$STATE/evidence/plan.json"
"${TF[@]}" output -json principals > "$STATE/principals.json"
databricks grants get table b2_ch16_dev.silver.appointments --output json > "$STATE/grants-dev.json"
databricks grants get table b2_ch16_prod.gold.weekly_pack --output json > "$STATE/grants-prod.json"
jq -n --slurpfile who "$STATE/principals.json" --slurpfile dev "$STATE/grants-dev.json" --slurpfile prod "$STATE/grants-prod.json" '
  def held($grants; $name): [$grants.privilege_assignments[]? | select(.principal == $name) | .privileges[]] | sort;
  {dev_sp_on_dev: held($dev[0]; $who[0].dev), dev_sp_on_prod: held($prod[0]; $who[0].dev),
   prod_sp_on_prod: held($prod[0]; $who[0].prod), analysts_on_prod: held($prod[0]; $who[0].analysts)}' > "$STATE/evidence/grants.json"
# Exit code 0 of plan -detailed-exitcode means no difference; 1 is an error; 2 means Terraform would change something.
if "${TF[@]}" plan -input=false -detailed-exitcode > "$STATE/evidence/second-plan.txt"; then rc=0; else rc=$?; fi
[ "$rc" -ne 1 ] || b2_die "the second plan failed; see $STATE/evidence/second-plan.txt"
jq -n --argjson code "$rc" '{second_plan_exit_code: $code}' > "$STATE/evidence/second-plan.json"
b2_lab_end
