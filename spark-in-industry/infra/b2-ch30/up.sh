#!/usr/bin/env bash
# Book 2, Chapter 30, platform lab b2-ch30: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch30
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
ROOT="/Volumes/b2_ch30_lab/lake/files"
EVENTS="$HERE/../../fixtures/b2-ch17"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch30_lab lake
databricks schemas create silver b2_ch30_lab >/dev/null; b2_made "schema b2_ch30_lab.silver"
databricks fs mkdir "dbfs:$ROOT/landing/events"
for f in events-batch-1 events-batch-2; do databricks fs cp "$EVENTS/$f.json" "dbfs:$ROOT/landing/events/$f.json"; done
# F8: the leftovers of a run that stopped halfway.
databricks fs mkdir "dbfs:$ROOT/staging/run-003"
for p in part-1 part-2; do databricks fs cp "$EVENTS/events-batch-1.json" "dbfs:$ROOT/staging/run-003/$p"; done
b2_dbx_upload stream_events.py slow_task.py
b2_dbx_job job.json
b2_dbx_job overlap-job.json
b2_up_end
