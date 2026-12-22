#!/usr/bin/env bash
# Book 2, Chapter 22, platform lab b2-ch22: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
MI="$(jq -r .principalId "$STATE/mi-prod.json")"
az role assignment list --all --assignee "$MI" --output json | jq '{assignments: [.[] | {role: .roleDefinitionName, scope: (.scope | sub("^.*/storageAccounts/"; ""))}]}' > "$STATE/roles-prod.json"
jq --arg account "$PROD" '{count: (.assignments | length), role: .assignments[0].role, scope_is_container: (.assignments[0].scope == ($account + "/blobServices/default/containers/lake"))}' "$STATE/roles-prod.json" > "$STATE/evidence/role-prod.json"
: > "$STATE/acls.jsonl"
for zone in landing bronze silver gold; do
  az storage fs access show --path "prod/$zone" --file-system lake --account-name "$PROD" --auth-mode login --output json \
    | jq -c --arg zone "$zone" --arg entry "user:$MI:" '{($zone): (.acl | split(",") | map(select(startswith($entry))) | .[0] | ltrimstr($entry))}' >> "$STATE/acls.jsonl"
done
jq -s add "$STATE/acls.jsonl" > "$STATE/evidence/acls.json"
# The probe runs in a container that carries the prod identity, so the answers are those of the identity and not yours.
az container create --name b2-ch22-probe --resource-group "$RG" --location "$LOCATION" --image "${B2_AZURE_CLI_IMAGE:-mcr.microsoft.com/azure-cli:latest}" \
  --os-type Linux --cpu 1 --memory 1.5 --restart-policy Never --assign-identity "$(jq -r .id "$STATE/mi-prod.json")" \
  --environment-variables "ACCOUNT=$PROD" "CLIENT_ID=$(jq -r .clientId "$STATE/mi-prod.json")" "PROBE=$(base64 -w0 "$HERE/probe.sh")" \
  --command-line '/bin/bash -c "echo $PROBE | base64 -d | bash"' --output none
b2_made "container-group b2-ch22-probe"
tries=0
while state="$(az container show --name b2-ch22-probe --resource-group "$RG" --query instanceView.state --output tsv)"; [ "$state" != Succeeded ] && [ "$state" != Failed ]; do
  tries=$((tries + 1)); [ "$tries" -lt 60 ] || b2_die "the probe container is still $state"
  sleep 10
done
az container logs --name b2-ch22-probe --resource-group "$RG" > "$STATE/probe.log"
grep '^RESULT ' "$STATE/probe.log" | cut -c8- | jq -s '{(.[].action): .[]} | add' > "$STATE/probe-grouped.json" || b2_die "the probe printed no result; see $STATE/probe.log"
jq . "$STATE/probe-grouped.json" > "$STATE/evidence/probe.json"
az storage fs file exists --path prod/landing/facilities.csv --file-system lake --account-name "$PROD" --auth-mode login --output json > "$STATE/evidence/landing-after.json"
b2_lab_end
