#!/usr/bin/env bash
# Book 2, Chapter 14, platform lab b2-ch14: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
for env in dev prod; do
  b2_dbx_catalog "b2_ch14_$env" landing
  databricks fs mkdir "dbfs:/Volumes/b2_ch14_$env/landing/files/landing"
  b2_dbx_inputs "/Volumes/b2_ch14_$env/landing/files/landing"
done
(cd "$HERE" && databricks bundle validate --target dev && databricks bundle validate --target prod)
b2_up_end
