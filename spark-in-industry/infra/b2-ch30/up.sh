#!/usr/bin/env bash
# Book 2, Chapter 30, platform lab b2-ch30: creates the lab's resources (draft v0.12). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch30
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
FIX="$HERE/../../fixtures/b2-ch30"
ROOT="/Volumes/b2_ch30_lab/ops/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
b2_dbx_catalog b2_ch30_lab ops
for d in F5 F6/landing F7 F8 F9 F10 checkpoints; do databricks fs mkdir "dbfs:$ROOT/$d"; done
databricks fs cp "$INPUTS/facilities.csv" "dbfs:$ROOT/facilities.csv"
# Only the files that the jobs read. The logs, listings and settings of the incidents stay with the reader.
for f in F5/events.csv F5/report-settings.json F6/landing/events-01.json F6/landing/events-02.json F6/landing/events-03.json F7/partition-writes.csv \
  F8/run-registry.csv F8/staging-files.csv F9/appointments.csv F9/front-desk-totals.csv F9/transform.sql F10/kiosks.csv F10/pings-week-1.csv F10/pings-week-2.csv; do
  databricks fs cp "$FIX/$f" "dbfs:$ROOT/$f"
done
b2_dbx_upload incidents_ops.py stream_events.py partition_task.py
b2_dbx_job ops-job.json
b2_dbx_job events-job.json
b2_dbx_job overlap-job.json
b2_up_end
