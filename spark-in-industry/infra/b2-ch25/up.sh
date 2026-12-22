#!/usr/bin/env bash
# Book 2, Chapter 25, platform lab b2-ch25: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch25
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need gcloud jq python3
PROJECT="${B2_GCP_PROJECT:?set B2_GCP_PROJECT}"
REGION="${B2_GCP_REGION:-australia-southeast1}"
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
BUCKET="b2-ch25-lake-$PROJECT"
drop_bucket() { gcloud storage rm --recursive "gs://$1" --project "$PROJECT"; }
delete_sa() { gcloud iam service-accounts delete "$1" --project "$PROJECT" --quiet; }
SA="b2-ch25-job-sa@$PROJECT.iam.gserviceaccount.com"
list_lab_resources() {
  b2_gcp_common || return 1
}

b2_up_begin
b2_gcp_bucket
for zone in landing bronze silver gold; do gcloud storage managed-folders create "gs://$BUCKET/$zone/"; b2_made "managed-folder $zone/"; done
gcloud storage cp "$INPUTS"/*.csv "gs://$BUCKET/landing/"
gcloud storage cp "$INPUTS"/*.csv "gs://$BUCKET/bronze/"
gcloud iam service-accounts create b2-ch25-job-sa --project "$PROJECT" --display-name "Lab b2-ch25: weekly job"
b2_made "service-account $SA"
# The bindings of fixtures/b2-ch25/role-bindings.json. A new service account can take some seconds to become visible.
bind() {
  local tries=0
  until gcloud storage managed-folders add-iam-policy-binding "gs://$BUCKET/$1/" --member "serviceAccount:$SA" --role "$2" >/dev/null; do
    tries=$((tries + 1)); [ "$tries" -lt 12 ] || b2_die "binding failed: $1 $2"
    sleep 10
  done
}
bind bronze roles/storage.objectViewer
bind silver roles/storage.objectAdmin
bind gold roles/storage.objectAdmin
# You may act as this one service account during the lab. The binding is on the account itself and ends with it.
ME="$(gcloud config get-value account)"
gcloud iam service-accounts add-iam-policy-binding "$SA" --project "$PROJECT" --member "user:$ME" --role roles/iam.serviceAccountTokenCreator >/dev/null
b2_up_end
