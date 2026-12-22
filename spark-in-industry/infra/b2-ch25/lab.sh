#!/usr/bin/env bash
# Book 2, Chapter 25, platform lab b2-ch25: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
gcloud storage ls --json "gs://$BUCKET/landing/*.csv" | jq '{files: ([.[].metadata.name | ltrimstr("landing/")] | sort), bytes: ([.[].metadata.size | tonumber] | add)}' > "$STATE/evidence/landing.json"
: > "$STATE/roles.jsonl"
for zone in landing bronze silver gold; do
  gcloud storage managed-folders get-iam-policy "gs://$BUCKET/$zone/" --format=json | jq -c --arg zone "$zone" --arg who "serviceAccount:$SA" \
    '{($zone): [.bindings[]? | select(.members | index($who)) | .role]}' >> "$STATE/roles.jsonl"
done
jq -s add "$STATE/roles.jsonl" > "$STATE/evidence/roles.json"
AS=(--impersonate-service-account "$SA")
# The permission to impersonate can take a minute or two to work.
tries=0
until gcloud storage cp "gs://$BUCKET/bronze/facilities.csv" "$STATE/read-by-job.csv" "${AS[@]}"; do
  tries=$((tries + 1)); [ "$tries" -lt 12 ] || b2_die "the service account cannot read bronze/"
  sleep 15
done
gcloud storage cp "$STATE/read-by-job.csv" "gs://$BUCKET/silver/lab-check.csv" "${AS[@]}"
jq -n --arg sha "$(sha256sum "$STATE/read-by-job.csv" | cut -d' ' -f1)" '{read_bronze_sha256: $sha, wrote_silver: true}' > "$STATE/evidence/allowed.json"
b2_expect_denied denied-write.json "create an object in landing/" "403|does not have storage[.]objects[.]|permission" gcloud storage cp "$STATE/read-by-job.csv" "gs://$BUCKET/landing/not-allowed.csv" "${AS[@]}"
b2_expect_denied denied-delete.json "delete an object in bronze/" "403|does not have storage[.]objects[.]|permission" gcloud storage rm "gs://$BUCKET/bronze/facilities.csv" "${AS[@]}"
gcloud storage ls --json "gs://$BUCKET/bronze/facilities.csv" | jq '{still_there: (length == 1)}' > "$STATE/evidence/bronze-after.json"
b2_lab_end
