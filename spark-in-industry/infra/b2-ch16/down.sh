#!/usr/bin/env bash
# Book 2, Chapter 16, platform lab b2-ch16: removes the lab's resources and proves that none is left (draft v0.11). Staged, NOT RUN.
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

b2_down_begin
if [ -s "$STATE/terraform.tfstate" ]; then
  "${TF[@]}" init -input=false -reconfigure -backend-config="path=$STATE/terraform.tfstate"
  "${TF[@]}" destroy -input=false -auto-approve -var "analysts_group=${TF_VAR_analysts_group:?set TF_VAR_analysts_group as for up.sh}"
fi
# Anything that Terraform's state did not know about is still found by name, and removed.
b2_snapshot
b2_each warehouse databricks warehouses delete
b2_each service-principal b2_dbx_delete_sp
b2_each catalog databricks catalogs delete --force
b2_teardown_check
