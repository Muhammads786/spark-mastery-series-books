#!/usr/bin/env bash
# Book 2, Chapter 13, platform lab b2-ch13: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch13
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch13_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_lab_begin
b2_dbx_run b2-ch13-weekly run.json
b2_dbx_fetch "$ROOT/evidence/pack" pack.json
databricks jobs get "$(b2_job_id b2-ch13-weekly)" --output json > "$STATE/evidence/job.json"
# The same job with a parameter that is not a Monday: the pack task must refuse it.
b2_dbx_run b2-ch13-weekly refused-run.json '{"week_start": "2026-03-31"}'
jq '{task_results: ([.tasks[] | {key: .task_key, value: .state.result_state}] | from_entries)}' "$STATE/evidence/refused-run.json" > "$STATE/evidence/refused-tasks.json"
b2_lab_end
