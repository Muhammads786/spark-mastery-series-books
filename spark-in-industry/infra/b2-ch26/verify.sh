#!/usr/bin/env bash
# Book 2, Chapter 26, platform lab b2-ch26: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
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

b2_verify_begin
b2_check "the serverless batch succeeded on runtime 2.3" b2_evidence batch.json
b2_check "the cluster was a single node with a 15-minute idle limit" b2_evidence cluster.json
b2_check "the cluster job finished" b2_evidence cluster-job.json
b2_check "the serverless run published the reference pack" b2_evidence serverless-pack.json
b2_check "the cluster run published the reference pack" b2_evidence cluster-pack.json
b2_verify_end
