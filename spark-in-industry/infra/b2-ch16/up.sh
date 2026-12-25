#!/usr/bin/env bash
# Book 2, Chapter 16, platform lab b2-ch16: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
: "${TF_VAR_analysts_group:?set TF_VAR_analysts_group to an existing account group that stands for analysts}"
"${TF[@]}" init -input=false -reconfigure -backend-config="path=$STATE/terraform.tfstate"
"${TF[@]}" validate
"${TF[@]}" plan -input=false -out="$STATE/b2-ch16.tfplan"
"${TF[@]}" show -json "$STATE/b2-ch16.tfplan" > "$STATE/plan-full.json"
b2_made "terraform-state $STATE/terraform.tfstate"
if "${TF[@]}" apply -input=false "$STATE/b2-ch16.tfplan"; then applied=0; else applied=$?; fi
# Terraform creates these resources itself, so they are recorded from the listings, also after a partial apply.
for kind in catalog warehouse service-principal; do b2_record_new "$kind"; done
[ "$applied" = 0 ] || b2_die "terraform apply failed (exit $applied)"
b2_up_end
