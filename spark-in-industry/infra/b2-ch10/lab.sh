#!/usr/bin/env bash
# Book 2, Chapter 10, platform lab b2-ch10: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch10
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch10_dev/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_lab_begin
b2_dbx_run b2-ch10-setup setup-run.json
b2_dbx_run b2-ch10-dev-probe run.json
b2_dbx_fetch "$ROOT/evidence/probe" probe.json
APP="$(cat "$STATE/b2-ch10-dev-sp.application-id")"
for env in dev prod; do databricks grants get catalog "b2_ch10_$env" --output json > "$STATE/grants-$env.json"; done
jq -n --arg app "$APP" --slurpfile dev "$STATE/grants-dev.json" --slurpfile prod "$STATE/grants-prod.json" \
  '{dev: [$dev[0].privilege_assignments[]? | select(.principal == $app) | .privileges[]], prod: [$prod[0].privilege_assignments[]? | select(.principal == $app) | .privileges[]]}' > "$STATE/evidence/grants.json"
b2_lab_end
