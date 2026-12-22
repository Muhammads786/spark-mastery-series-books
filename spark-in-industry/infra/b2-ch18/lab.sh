#!/usr/bin/env bash
# Book 2, Chapter 18, platform lab b2-ch18: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch18
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch18_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_lab_begin
b2_dbx_run b2-ch18-weekly run-good.json
b2_dbx_fetch "$ROOT/evidence/pack" pack.json
# The input folder of this run does not exist, so the job must fail and the notification must be sent.
b2_dbx_run b2-ch18-weekly run-failed.json '{"input": "/Volumes/b2_ch18_lab/lake/files/landing-missing"}'
JOB="$(b2_job_id b2-ch18-weekly)"
databricks jobs get "$JOB" --output json > "$STATE/evidence/job.json"
databricks jobs list-runs --job-id "$JOB" --output json > "$STATE/runs.json"
jq '(if type == "array" then . else .runs end) | {runs: length, results: ([.[].state.result_state] | sort), alert: (map(select(.state.result_state == "FAILED")) | .[0] | {what: ("job " + .run_name + " failed"), run_id, when: (.end_time / 1000 | floor | todate), message: .state.state_message, next_step: "open the run page, read the first error, then follow the runbook"})}' "$STATE/runs.json" > "$STATE/evidence/history.json"
b2_lab_end
