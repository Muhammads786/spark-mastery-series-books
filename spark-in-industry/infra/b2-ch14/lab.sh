#!/usr/bin/env bash
# Book 2, Chapter 14, platform lab b2-ch14: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch14
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
B2_WORKSPACE_DIR=/Shared
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_lab_begin
for env in dev prod; do
  (cd "$HERE" && databricks bundle deploy --target "$env")
  (cd "$HERE" && databricks bundle summary --target "$env" --output json) > "$STATE/evidence/summary-$env.json"
  JOB="$(jq -er .resources.jobs.healix_weekly.id "$STATE/evidence/summary-$env.json")" || b2_die "the $env target has no deployed job"
  b2_made "job $JOB weekly-$env"
  b2_dbx_run "weekly-$env" "run-$env.json"
  b2_dbx_fetch "/Volumes/b2_ch14_$env/landing/files/evidence/pack" "pack-$env.json"
  databricks jobs get "$JOB" --output json > "$STATE/evidence/job-$env.json"
done
b2_lab_end
