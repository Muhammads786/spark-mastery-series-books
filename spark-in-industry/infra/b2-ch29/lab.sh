#!/usr/bin/env bash
# Book 2, Chapter 29, platform lab b2-ch29: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch29
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
IN="/Volumes/b2_ch29_prod/bronze/files"; OUT="/Volumes/b2_ch29_prod/gold/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_lab_begin
APP="$(cat "$STATE/b2-ch29-job-sp.application-id")"
# F3: the read permission on bronze is removed, the job fails, the permission comes back, the job succeeds.
b2_dbx_grant remove schema b2_ch29_prod.bronze "$APP" READ_VOLUME
b2_dbx_run b2-ch29-weekly f3-failed.json
b2_dbx_grant add schema b2_ch29_prod.bronze "$APP" READ_VOLUME
b2_dbx_run b2-ch29-weekly f3-recovered.json
b2_dbx_fetch "$OUT/evidence/pack" f3-pack.json
# F4: the target is prod and the catalog is the dev catalog. The job compares the two before it reads anything.
b2_dbx_run b2-ch29-weekly f4-failed.json '{"catalog": "b2_ch29_dev"}'
b2_dbx_run b2-ch29-weekly f4-recovered.json
b2_dbx_fetch "$OUT/evidence/pack" f4-pack.json
save_error() { # RUN_RECORD EVIDENCE_FILE: the error text of the failed task
  local task; task="$(jq -er '.tasks[0].run_id' "$STATE/evidence/$1")"
  databricks jobs get-run-output "$task" --output json | jq '{error: ((.error // "") + " " + (.error_trace // "") + " " + (.logs // ""))}' > "$STATE/evidence/$2"
}
save_error f3-failed.json f3-error.json
save_error f4-failed.json f4-error.json
databricks fs ls "dbfs:/Volumes/b2_ch29_dev/gold/files" --output json | jq '{objects_in_dev_gold: length}' > "$STATE/evidence/f4-dev-untouched.json"
b2_lab_end
