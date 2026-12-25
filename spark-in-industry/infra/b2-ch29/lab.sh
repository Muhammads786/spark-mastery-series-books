#!/usr/bin/env bash
# Book 2, Chapter 29, platform lab b2-ch29: carries out the lab steps and saves the evidence (draft v0.12). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch29
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
FIX="$HERE/../../fixtures/b2-ch29"
IN="/Volumes/b2_ch29_prod/bronze/files"; SILVER="/Volumes/b2_ch29_prod/silver/files"
PROD="/Volumes/b2_ch29_prod/gold/files"; DEV="/Volumes/b2_ch29_dev/gold/files"; DATA="/Volumes/b2_ch29_data/lab/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

# save_error RUN_RECORD EVIDENCE_FILE: the error text of the task that failed in this run
save_error() {
  local task
  task="$(jq -er '[.tasks[] | select(.state.result_state == "FAILED")][-1].run_id' "$STATE/evidence/$1")" || b2_die "no failed task in $1"
  databricks jobs get-run-output "$task" --output json | jq '{error: ((.error // "") + " " + (.error_trace // "") + " " + (.logs // ""))}' > "$STATE/evidence/$2"
}
# save_names VOLUME_FOLDER EVIDENCE_FILE KEY: the sorted names in a folder
save_names() {
  databricks fs ls "dbfs:$1" --output json | jq --arg key "$3" '{($key): ([.[]?.name | sub("/$"; "")] | sort)}' > "$STATE/evidence/$2"
}
# one_incident NAME: true when lab.sh was started without a list, or when NAME is in the list
ONLY=" $* "
one_incident() { [ "$ONLY" = "  " ] || [[ "$ONLY" == *" $1 "* ]]; }
check_access() { # EVIDENCE_FILE: required-access.json against the effective grants of now
  local zone args=()
  for zone in bronze silver gold; do
    databricks grants get-effective volume "b2_ch29_prod.$zone.files" --output json > "$STATE/grants-$zone.json" || b2_die "the grants of $zone cannot be read"
    args+=("b2_ch29_prod.$zone.files=$STATE/grants-$zone.json")
  done
  python3 "$HERE/check_access.py" "$HERE/required-access.json" "$APP" "${args[@]}" > "$STATE/evidence/$1"
}

b2_lab_begin
APP="$(cat "$STATE/b2-ch29-job-sp.application-id")"
table_run() { b2_dbx_run b2-ch29-tables "$1-$2-run.json" "{\"incident\": \"$3\", \"phase\": \"$2\"}"; b2_dbx_fetch "$DATA/evidence/$1-$2" "$1-$2.json"; }

if one_incident F1; then
  for phase in baseline inject recover negative; do table_run f1 "$phase" F1; done
  save_error f1-inject-run.json f1-inject-error.json
  save_error f1-negative-run.json f1-negative-error.json
fi

if one_incident F2; then
  for phase in baseline inject recover negative; do table_run f2 "$phase" F2; done
  save_error f2-negative-run.json f2-negative-error.json
fi

if one_incident F3; then
  # Baseline: with all grants the job publishes the early pack.
  check_access f3-access-baseline.json
  b2_dbx_run b2-ch29-weekly f3-baseline-run.json '{"area": "f3", "input": "2026-03-30-early"}'
  save_names "$PROD/f3/packs" f3-packs-baseline.json packs
  # Injection: one privilege is removed. The extract succeeds, and the publication fails.
  b2_dbx_grant remove schema b2_ch29_prod.gold "$APP" WRITE_VOLUME
  check_access f3-access-broken.json
  b2_dbx_run b2-ch29-weekly f3-failed-run.json '{"area": "f3"}'
  save_error f3-failed-run.json f3-error.json
  jq '[.tasks[] | {(.task_key): .state.result_state}] | add' "$STATE/evidence/f3-failed-run.json" > "$STATE/evidence/f3-stages.json"
  save_names "$PROD/f3/packs" f3-packs-broken.json packs
  save_names "$SILVER/f3/2026-03-30/executions" f3-extracts-before.json executions
  # Recovery: the one privilege of the approved change, a check of the access, and a repair of the failed task only.
  jq '. + {approved_at: now | todate}' "$HERE/access-change-request.json" > "$STATE/evidence/f3-change.json"
  b2_dbx_grant add schema b2_ch29_prod.gold "$APP" "$(jq -er .privilege "$HERE/access-change-request.json")"
  check_access f3-access-restored.json
  RUN="$(jq -er .run_id "$STATE/evidence/f3-failed-run.json")"
  databricks jobs repair-run "$RUN" --rerun-all-failed-tasks --timeout 40m >/dev/null || b2_die "the repair of run $RUN did not succeed"
  databricks jobs get-run "$RUN" --output json > "$STATE/evidence/f3-repaired-run.json"
  b2_dbx_fetch "$PROD/f3/evidence" f3-pack.json
  save_names "$PROD/f3/packs" f3-packs-recovered.json packs
  save_names "$SILVER/f3/2026-03-30/executions" f3-extracts-after.json executions
  jq -s '{extracts_before: (.[0].executions | length), extracts_after: (.[1].executions | length), same: (.[0] == .[1])}' \
    "$STATE/evidence/f3-extracts-before.json" "$STATE/evidence/f3-extracts-after.json" > "$STATE/evidence/f3-resume.json"
fi

if one_incident F4; then
  # Baseline: prod has the early pack, and dev has a file of its own team.
  b2_dbx_run b2-ch29-weekly f4-baseline-run.json '{"area": "f4", "input": "2026-03-30-early"}'
  # Injection: the target stays prod, and the resolved catalog is dev. The run is green.
  b2_dbx_run b2-ch29-weekly f4-incident-run.json '{"area": "f4", "catalog": "b2_ch29_dev", "environment_check": "off"}'
  save_names "$PROD/f4/packs" f4-prod-stale.json packs
  save_names "$DEV/f4/packs" f4-dev-contaminated.json packs
  # Evidence first, then containment: the prod identity loses its access to dev.
  b2_dbx_fetch "$DEV/f4/packs/pack-1530d1fc922d/run-manifest" f4-preserved-manifest.json
  b2_dbx_grant remove schema b2_ch29_dev.gold "$APP" USE_SCHEMA READ_VOLUME WRITE_VOLUME
  b2_dbx_grant remove catalog b2_ch29_dev "$APP" USE_CATALOG
  # Recovery: the corrected deployment, a controlled replay, and the removal of exactly one folder from dev.
  b2_dbx_run b2-ch29-weekly f4-recovered-run.json '{"area": "f4"}'
  b2_dbx_fetch "$PROD/f4/evidence" f4-pack.json
  databricks fs rm --recursive "dbfs:$DEV/f4/packs/pack-1530d1fc922d"
  save_names "$DEV/f4/packs" f4-dev-clean.json packs
  b2_dbx_run b2-ch29-weekly f4-replay-run.json '{"area": "f4"}'
  save_names "$PROD/f4/packs" f4-prod-recovered.json packs
  # Negative test: the same wrong pair, with the control switched on.
  b2_dbx_run b2-ch29-weekly f4-negative-run.json '{"area": "f4", "catalog": "b2_ch29_dev"}'
  save_error f4-negative-run.json f4-negative-error.json
  save_names "$DEV/f4/packs" f4-dev-after-negative.json packs
fi
b2_lab_end
