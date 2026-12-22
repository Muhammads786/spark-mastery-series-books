#!/usr/bin/env bash
# Book 2, Chapter 23, platform lab b2-ch23: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
: "${B2_FABRIC_CAPACITY_ID:?set B2_FABRIC_CAPACITY_ID to the ID of a Fabric capacity or trial capacity that you may use}"
ME="$(az ad signed-in-user show --query id --output tsv)"
az group create --name "$RG" --location "$LOCATION" --tags "lab=$LAB" book=spark-mastery-book2 --output none; b2_made "resource-group $RG"
storage_account "$SA" landing scripts gold evidence
upload_inputs "$SA" landing
az storage fs file upload --source "$HERE/healix_job.py" --path scripts/healix_job.py --file-system lake --account-name "$SA" --auth-mode login --overwrite true --output none
# Synapse requires a SQL administrator. The password is made here, used once, and never printed or stored: the lab signs in with your Azure account.
az synapse workspace create --name "$WS" --resource-group "$RG" --location "$LOCATION" --storage-account "$SA" --file-system lake \
  --sql-admin-login-user b2ch23admin --sql-admin-login-password "$(python3 -c 'import secrets; print("Aa1!" + secrets.token_urlsafe(24))')" --tags "lab=$LAB" --output none
b2_made "synapse-workspace $WS"
IP="${B2_CLIENT_IP:?set B2_CLIENT_IP to the public IP address of this computer}"
az synapse workspace firewall-rule create --name lab-operator --workspace-name "$WS" --resource-group "$RG" --start-ip-address "$IP" --end-ip-address "$IP" --output none
az synapse spark pool create --name b2ch23pool --workspace-name "$WS" --resource-group "$RG" --node-count 3 --node-size Small \
  --spark-version "${B2_SYNAPSE_SPARK_VERSION:-3.5}" --enable-auto-pause true --delay 5 --tags "lab=$LAB" --output none
b2_made "spark-pool b2ch23pool"
jq -n --arg name b2-ch23-fabric --arg capacity "$B2_FABRIC_CAPACITY_ID" '{displayName: $name, capacityId: $capacity}' > "$STATE/fabric-request.json"
FID="$(b2_fabric --method post --url "$FABRIC_API/v1/workspaces" --headers Content-Type=application/json --body "@$STATE/fabric-request.json" --output json | jq -er .id)" || b2_die "the Fabric workspace was not created"
b2_made "fabric-workspace $FID b2-ch23-fabric"
b2_fabric --method post --url "$FABRIC_API/v1/workspaces/$FID/lakehouses" --headers Content-Type=application/json --body '{"displayName": "healix_lake"}' --output json > "$STATE/lakehouse.json"
b2_made "fabric-lakehouse healix_lake"
b2_up_end
