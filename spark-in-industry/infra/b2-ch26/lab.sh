#!/usr/bin/env bash
# Book 2, Chapter 26, platform lab b2-ch26: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
JOB_ARGS() { printf '%s\n' --week-start 2026-03-30 --input "gs://$BUCKET/landing/" --output "gs://$BUCKET/gold/$1" --evidence "gs://$BUCKET/evidence/$1"; }
mapfile -t ARGS < <(JOB_ARGS serverless)
gcloud dataproc batches submit pyspark "gs://$BUCKET/scripts/healix_job.py" --batch b2-ch26-serverless --project "$PROJECT" --region "$REGION" \
  --version "${B2_DATAPROC_RUNTIME:-2.3}" --service-account "$SA" --labels "lab=$LAB,book=spark-mastery-book2" -- "${ARGS[@]}"
b2_made "dataproc-batch b2-ch26-serverless"
gcloud dataproc batches describe b2-ch26-serverless --project "$PROJECT" --region "$REGION" --format=json > "$STATE/evidence/batch.json"
b2_gcp_fetch "gs://$BUCKET/evidence/serverless" serverless-pack.json
gcloud dataproc clusters create b2-ch26-small --project "$PROJECT" --region "$REGION" --single-node --master-machine-type n2-standard-4 \
  --image-version "${B2_DATAPROC_IMAGE:-2.3-debian12}" --service-account "$SA" --delete-max-idle 15m --labels "lab=$LAB,book=spark-mastery-book2"
b2_made "dataproc-cluster b2-ch26-small"
gcloud dataproc clusters describe b2-ch26-small --project "$PROJECT" --region "$REGION" --format=json > "$STATE/evidence/cluster.json"
mapfile -t ARGS < <(JOB_ARGS cluster)
gcloud dataproc jobs submit pyspark "gs://$BUCKET/scripts/healix_job.py" --id "b2-ch26-cluster-$(date -u +%Y%m%d%H%M%S)" --cluster b2-ch26-small \
  --project "$PROJECT" --region "$REGION" --labels "lab=$LAB" --format=json -- "${ARGS[@]}" > "$STATE/evidence/cluster-job.json"
b2_gcp_fetch "gs://$BUCKET/evidence/cluster" cluster-pack.json
delete_cluster b2-ch26-small
b2_lab_end
