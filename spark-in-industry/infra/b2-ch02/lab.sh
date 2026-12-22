#!/usr/bin/env bash
# Book 2, Chapter 2, platform lab b2-ch02: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch02
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch02_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_lab_begin
b2_dbx_run b2-ch02-setup setup-run.json
b2_dbx_run b2-ch02-identity-job run.json
b2_dbx_fetch "$ROOT/evidence/probe" probe.json
databricks jobs get "$(b2_job_id b2-ch02-identity-job)" --output json > "$STATE/evidence/job.json"
jq --arg app "$(cat "$STATE/b2-ch02-job-sp.application-id")" '{principal_is_service_principal: (.principal == $app)}' "$STATE/evidence/probe.json" > "$STATE/evidence/identity.json"
b2_lab_end
