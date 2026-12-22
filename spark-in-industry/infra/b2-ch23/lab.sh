#!/usr/bin/env bash
# Book 2, Chapter 23, platform lab b2-ch23: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch23
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need az jq python3
LOCATION="${B2_AZURE_LOCATION:-australiaeast}"
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
RG="b2-ch23-rg"
SUBSCRIPTION="$(az account show --query id --output tsv)" || b2_die "the Azure CLI is not signed in"
SUFFIX="${B2_AZURE_SUFFIX:-$(tr -d '-' <<<"$SUBSCRIPTION" | cut -c1-8)}"
SA="b2ch23lake$SUFFIX"; WS="b2-ch23-syn-$SUFFIX"; LAKE="abfss://lake@$SA.dfs.core.windows.net"
delete_fabric() { b2_fabric --method delete --url "$FABRIC_API/v1/workspaces/$1"; }
# storage_account NAME ZONE...   One account with the container "lake" and the zone folders.
storage_account() {
  local name="$1" zone; shift
  az storage account create --name "$name" --resource-group "$RG" --location "$LOCATION" --sku Standard_LRS --kind StorageV2 \
    --enable-hierarchical-namespace true --min-tls-version TLS1_2 --allow-blob-public-access false --allow-shared-key-access false --tags "lab=$LAB" --output none
  b2_made "storage-account $name"
  az role assignment create --assignee-object-id "$ME" --assignee-principal-type User --role "Storage Blob Data Owner" \
    --scope "/subscriptions/$SUBSCRIPTION/resourceGroups/$RG/providers/Microsoft.Storage/storageAccounts/$name" --output none
  local tries=0
  until az storage fs create --name lake --account-name "$name" --auth-mode login --output none; do
    tries=$((tries + 1)); [ "$tries" -lt 20 ] || b2_die "no data access on $name after the role assignment"
    sleep 15
  done
  for zone in "$@"; do az storage fs directory create --name "$zone" --file-system lake --account-name "$name" --auth-mode login --output none; done
}
upload_inputs() { # ACCOUNT FOLDER
  local file
  for file in "$INPUTS"/*.csv; do
    az storage fs file upload --source "$file" --path "$2/$(basename "$file")" --file-system lake --account-name "$1" --auth-mode login --overwrite true --output none
  done
}
list_lab_resources() {
  b2_az_groups || return 1
  b2_fabric_workspaces || return 1
}

b2_lab_begin
az synapse spark job submit --name b2-ch23-weekly --workspace-name "$WS" --spark-pool-name b2ch23pool --language PySpark --executor-size Small --executors 2 \
  --main-definition-file "$LAKE/scripts/healix_job.py" --output json \
  --arguments --week-start 2026-03-30 --input "$LAKE/landing" --output "$LAKE/gold" --evidence "$LAKE/evidence/pack" > "$STATE/submit.json"
BATCH="$(jq -er .id "$STATE/submit.json")"
tries=0
while :; do
  az synapse spark job show --livy-id "$BATCH" --workspace-name "$WS" --spark-pool-name b2ch23pool --output json > "$STATE/evidence/synapse-run.json"
  result="$(jq -r '.result // "Uncertain"' "$STATE/evidence/synapse-run.json")"
  [ "$result" = Uncertain ] || break
  tries=$((tries + 1)); [ "$tries" -lt 90 ] || b2_die "Synapse job $BATCH has no result yet"
  sleep 20
done
echo "Synapse job $BATCH ended: $result"
b2_az_fetch "$SA" evidence/pack synapse-pack.json
echo "Now run the Fabric part by hand (README.md, steps 5 to 7), and save its evidence as $STATE/evidence/fabric-pack.json."
b2_lab_end
