#!/usr/bin/env bash
# Book 2, Chapter 8, platform lab b2-ch08: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch08
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch08_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_lab_begin
b2_dbx_run b2-ch08-weekly-pack run.json
b2_dbx_fetch "$ROOT/evidence/pack" pack.json
databricks jobs get "$(b2_job_id b2-ch08-weekly-pack)" --output json > "$STATE/job-definition.json"
# The check runs in Python: on Windows, jq.exe receives a "/Volumes/..." argument rewritten as a Windows path (MSYS).
python3 "$HERE/../lib/ch08_config_check.py" "$HERE/book2.toml" < "$STATE/job-definition.json" > "$STATE/evidence/config.json"
b2_lab_end
