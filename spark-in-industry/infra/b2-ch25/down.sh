#!/usr/bin/env bash
# Book 2, Chapter 25, platform lab b2-ch25: removes the lab's resources and proves that none is left (draft v0.11). Staged, NOT RUN.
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

b2_down_begin
b2_snapshot
b2_each bucket drop_bucket
b2_each service-account delete_sa
b2_teardown_check
