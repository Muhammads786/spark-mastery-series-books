#!/usr/bin/env bash
# Book 2, Chapter 3, platform lab b2-ch03: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch03
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
ROOT="/Volumes/b2_ch03_lab/libs/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
cp -R "$HERE/healix_rules" "$STATE/healix_rules"
python3 -m pip wheel --no-deps --wheel-dir "$STATE/dist" "$STATE/healix_rules"
WHEEL=healix_rules-1.0.0-py3-none-any.whl
[ -f "$STATE/dist/$WHEEL" ] || b2_die "the wheel was not built: $WHEEL"
b2_dbx_catalog b2_ch03_lab libs
databricks fs cp "$STATE/dist/$WHEEL" "dbfs:$ROOT/$WHEEL"
b2_dbx_upload library_check.py
b2_dbx_job job.json
b2_up_end
