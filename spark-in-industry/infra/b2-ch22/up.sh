#!/usr/bin/env bash
# Book 2, Chapter 22, platform lab b2-ch22: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch22
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need az jq python3
LOCATION="${B2_AZURE_LOCATION:-australiaeast}"
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
RG="b2-ch22-rg"
SUBSCRIPTION="$(az account show --query id --output tsv)" || b2_die "the Azure CLI is not signed in"
SUFFIX="${B2_AZURE_SUFFIX:-$(tr -d '-' <<<"$SUBSCRIPTION" | cut -c1-8)}"
DEV="b2ch22dev$SUFFIX"; PROD="b2ch22prod$SUFFIX"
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
}

b2_up_begin
ME="$(az ad signed-in-user show --query id --output tsv)"
az group create --name "$RG" --location "$LOCATION" --tags "lab=$LAB" book=spark-mastery-book2 --output none; b2_made "resource-group $RG"
storage_account "$DEV" dev dev/landing dev/bronze dev/silver dev/gold
storage_account "$PROD" prod prod/landing prod/bronze prod/silver prod/gold
for env in dev prod; do
  az identity create --name "mi-b2-ch22-$env" --resource-group "$RG" --location "$LOCATION" --tags "lab=$LAB" --output json > "$STATE/mi-$env.json"
  b2_made "managed-identity mi-b2-ch22-$env"
done
upload_inputs "$PROD" prod/landing
upload_inputs "$PROD" prod/bronze
# The role assignments of fixtures/b2-ch22/role-assignments.json: Reader, at the scope of one container.
for pair in "dev $DEV" "prod $PROD"; do
  read -r env account <<<"$pair"
  az role assignment create --assignee-object-id "$(jq -r .principalId "$STATE/mi-$env.json")" --assignee-principal-type ServicePrincipal \
    --role "Storage Blob Data Reader" --output none \
    --scope "/subscriptions/$SUBSCRIPTION/resourceGroups/$RG/providers/Microsoft.Storage/storageAccounts/$account/blobServices/default/containers/lake"
done
# The directory ACLs of fixtures/b2-ch22/directory-acls.json. Execute (--x) on the parents lets the identity pass through.
MI="$(jq -r .principalId "$STATE/mi-prod.json")"
BASE="user::rwx,group::r-x,other::---"
acl() { az storage fs access set --acl "$BASE,$1" --path "$2" --file-system lake --account-name "$PROD" --auth-mode login --output none; }
acl "user:$MI:--x" /
acl "user:$MI:--x" prod
for zone in landing bronze; do acl "user:$MI:r-x" "prod/$zone"; done
for zone in silver gold; do acl "user:$MI:rwx,default:user::rwx,default:group::r-x,default:other::---,default:user:$MI:rwx" "prod/$zone"; done
b2_up_end
