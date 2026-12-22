#!/usr/bin/env bash
# Book 2, Chapter 25, platform lab b2-ch25: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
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

b2_verify_begin
b2_check "nine input files with the expected total size are in landing/" b2_evidence landing.json
b2_check "the service account has the three roles of Section 25.3, one on each managed folder, and none on landing/" b2_evidence roles.json
b2_check "as the service account: read bronze/ and wrote silver/" b2_evidence allowed.json
b2_check "writing to landing/ was refused" b2_evidence denied-write.json
b2_check "deleting from bronze/ was refused" b2_evidence denied-delete.json
b2_check "the object is still in bronze/" b2_evidence bronze-after.json
b2_verify_end
