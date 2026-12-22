#!/usr/bin/env bash
# Book 2, Chapter 17, platform lab b2-ch17: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch17
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
ROOT="/Volumes/b2_ch17_lab/lake/files"
EVENTS="$HERE/../../fixtures/b2-ch17"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch17_lab lake
databricks schemas create silver b2_ch17_lab >/dev/null; b2_made "schema b2_ch17_lab.silver"
databricks fs mkdir "dbfs:$ROOT/landing/events"
b2_dbx_upload stream_events.py
b2_dbx_job job.json
b2_up_end
