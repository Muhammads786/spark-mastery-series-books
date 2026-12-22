#!/usr/bin/env bash
# Book 2, Chapter 27, platform lab b2-ch27: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
bq_query totals.json "SELECT 'pack' AS source, COUNT(*) AS n, SUM(attended) AS attended FROM $DATASET.pack UNION ALL SELECT 'warehouse_copy', COUNT(*), SUM(attended) FROM $DATASET.warehouse_copy ORDER BY source"
bq_query mismatches.json "SELECT COALESCE(p.clinic, w.clinic) AS clinic, p.attended AS pack, w.attended AS warehouse FROM $DATASET.pack AS p FULL OUTER JOIN $DATASET.warehouse_copy AS w ON p.clinic = w.clinic AND p.week = w.week WHERE p.attended IS DISTINCT FROM w.attended ORDER BY clinic"
jq '{count: length, rows: .}' "$STATE/evidence/mismatches.json" > "$STATE/mismatches-counted.json"
mv "$STATE/mismatches-counted.json" "$STATE/evidence/mismatches.json"
bq_query external.json "SELECT clinic, CAST(week AS STRING) AS week, attended FROM $DATASET.pack_external ORDER BY clinic"
bq --project_id="$PROJECT" show --format=json "$PROJECT:$DATASET.pack_external" | jq '{type, uri: .externalDataConfiguration.sourceUris[0]}' > "$STATE/evidence/external-table.json"
b2_lab_end
