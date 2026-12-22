#!/usr/bin/env bash
# Book 2, Chapter 27, platform lab b2-ch27: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch27
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need gcloud bq jq python3
PROJECT="${B2_GCP_PROJECT:?set B2_GCP_PROJECT}"
REGION="${B2_GCP_REGION:-australia-southeast1}"
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
BUCKET="b2-ch27-lake-$PROJECT"
drop_bucket() { gcloud storage rm --recursive "gs://$1" --project "$PROJECT"; }
delete_sa() { gcloud iam service-accounts delete "$1" --project "$PROJECT" --quiet; }
FIX="$HERE/../../fixtures/b2-ch27"
DATASET=b2_ch27_lab
# bq prints nothing, and no error, when a project has no dataset; only after a successful exit is that read as an empty list.
bq_datasets() { local out; out="$(bq ls --project_id="$PROJECT" --max_results=1000 --format=json)" || return 1; printf '%s' "${out:-[]}"; }
list_datasets() { b2_list bigquery-dataset '.[]? | .datasetReference.datasetId | select(startswith("b2_ch27"))' bq_datasets; }
delete_dataset() { bq --project_id="$PROJECT" rm --recursive --force --dataset "$PROJECT:$1"; }
bq_query() { # EVIDENCE_FILE SQL
  bq --project_id="$PROJECT" --location="$REGION" query --use_legacy_sql=false --format=json --quiet "$2" > "$STATE/evidence/$1"
}
list_lab_resources() {
  list_datasets || return 1
  b2_gcp_common || return 1
}

b2_up_begin
b2_gcp_bucket
gcloud storage cp "$FIX/pack.csv" "gs://$BUCKET/gold/weekly_pack/pack.csv"
bq --project_id="$PROJECT" --location="$REGION" mk --dataset --label "lab:$LAB" --label book:spark-mastery-book2 "$PROJECT:$DATASET"
b2_made "bigquery-dataset $DATASET"
SCHEMA=clinic:STRING,week:DATE,attended:INTEGER
bq --project_id="$PROJECT" --location="$REGION" load --source_format=CSV --skip_leading_rows=1 "$PROJECT:$DATASET.pack" "$FIX/pack.csv" "$SCHEMA"
bq --project_id="$PROJECT" --location="$REGION" load --source_format=CSV --skip_leading_rows=1 "$PROJECT:$DATASET.warehouse_copy" "$FIX/warehouse-copy.csv" "$SCHEMA"
bq --project_id="$PROJECT" --location="$REGION" query --use_legacy_sql=false --quiet "CREATE EXTERNAL TABLE $DATASET.pack_external (clinic STRING, week DATE, attended INT64) OPTIONS (format = 'CSV', skip_leading_rows = 1, uris = ['gs://$BUCKET/gold/weekly_pack/*.csv'])"
b2_made "bigquery-tables pack, warehouse_copy, pack_external"
b2_up_end
