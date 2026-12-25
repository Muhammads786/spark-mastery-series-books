#!/usr/bin/env bash
# Book 2, Chapter 28, platform lab b2-ch28: carries out the lab steps and saves the evidence (draft v0.12). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch28
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch28_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_lab_begin
b2_dbx_run b2-ch28-weekly incident-run.json
b2_dbx_fetch "$ROOT/evidence/pack" incident-pack.json
databricks fs ls "dbfs:$ROOT/landing/2026-03-30" --output json | jq '{files: ([.[].name] | sort)}' > "$STATE/evidence/incident-landing.json"
# Recovery: the same job and the same code, with the folder that has the extracts, and with the guard switched on.
b2_dbx_run b2-ch28-weekly recovery-run.json '{"input": "/Volumes/b2_ch28_lab/lake/files/landing/2026-03-30-late", "min_rows": "1"}'
b2_dbx_fetch "$ROOT/evidence/pack" recovery-pack.json
# Prevention: with the guard on, the empty folder must make the run fail.
b2_dbx_run b2-ch28-weekly guarded-run.json '{"min_rows": "1"}'
databricks jobs list-runs --job-id "$(b2_job_id b2-ch28-weekly)" --output json | jq '(if type == "array" then . else .runs end) | sort_by(.start_time) | {results: map(.state.result_state)}' > "$STATE/evidence/history.json"
if [ ! -e "$STATE/evidence/post-incident-report.json" ]; then cp "$HERE/post-incident-report-form.json" "$STATE/evidence/post-incident-report.json"; fi
echo "Fill in $STATE/evidence/post-incident-report.json, then run verify.sh."
b2_lab_end
