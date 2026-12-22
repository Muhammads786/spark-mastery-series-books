#!/usr/bin/env bash
# Book 2, Chapter 26, platform lab b2-ch26: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch26
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need gcloud jq python3
PROJECT="${B2_GCP_PROJECT:?set B2_GCP_PROJECT}"
REGION="${B2_GCP_REGION:-australia-southeast1}"
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
BUCKET="b2-ch26-lake-$PROJECT"
drop_bucket() { gcloud storage rm --recursive "gs://$1" --project "$PROJECT"; }
delete_sa() { gcloud iam service-accounts delete "$1" --project "$PROJECT" --quiet; }
SA="b2-ch26-job-sa@$PROJECT.iam.gserviceaccount.com"
list_clusters() { b2_list dataproc-cluster '.[]? | .clusterName | select(startswith("b2-ch26"))' gcloud dataproc clusters list --project "$PROJECT" --region "$REGION" --format=json; }
list_batches() { b2_list dataproc-batch '.[]? | .name | split("/") | last | select(startswith("b2-ch26"))' gcloud dataproc batches list --project "$PROJECT" --region "$REGION" --format=json; }
delete_cluster() { gcloud dataproc clusters delete "$1" --project "$PROJECT" --region "$REGION" --quiet; }
delete_batch() { gcloud dataproc batches delete "$1" --project "$PROJECT" --region "$REGION" --quiet; }
project_roles() { # Role bindings of the lab's service accounts on the project itself
  b2_list project-role '.bindings[]? | .role as $r | .members[] | select(test("serviceAccount:b2-ch26-")) | "\($r) \(.)"' gcloud projects get-iam-policy "$PROJECT" --format=json
}
remove_role() { gcloud projects remove-iam-policy-binding "$PROJECT" --member "serviceAccount:$SA" --role "$1" --condition=None --format=none; }
list_lab_resources() {
  list_clusters || return 1
  list_batches || return 1
  project_roles || return 1
  b2_gcp_common || return 1
}

b2_up_begin
b2_gcp_bucket
gcloud storage cp "$INPUTS"/*.csv "gs://$BUCKET/landing/"
gcloud storage cp "$HERE/healix_job.py" "gs://$BUCKET/scripts/healix_job.py"
gcloud iam service-accounts create b2-ch26-job-sa --project "$PROJECT" --display-name "Lab b2-ch26: Spark runtime"
b2_made "service-account $SA"
tries=0
until gcloud projects add-iam-policy-binding "$PROJECT" --member "serviceAccount:$SA" --role roles/dataproc.worker --condition=None --format=none; do
  tries=$((tries + 1)); [ "$tries" -lt 12 ] || b2_die "the worker role was not granted"
  sleep 10
done
b2_made "project-role roles/dataproc.worker serviceAccount:$SA"
gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" --member "serviceAccount:$SA" --role roles/storage.objectAdmin >/dev/null
b2_up_end
