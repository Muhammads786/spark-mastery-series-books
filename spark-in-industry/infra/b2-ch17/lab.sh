#!/usr/bin/env bash
# Book 2, Chapter 17, platform lab b2-ch17: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
run_number=1
for file in events-batch-1 events-batch-2 events-batch-3-redelivery; do
  databricks fs cp "$EVENTS/$file.json" "dbfs:$ROOT/landing/events/$file.json"
  b2_dbx_run b2-ch17-events "run-$run_number.json"
  b2_dbx_fetch "$ROOT/evidence/stream" "stream-$run_number.json"
  run_number=$((run_number + 1))
done
# A restart with no new file: the checkpoint says that everything has been read.
b2_dbx_run b2-ch17-events run-4.json
b2_dbx_fetch "$ROOT/evidence/stream" stream-4.json
jq -s '{same_query: ((map(.query_id) | unique | length) == 1)}' "$STATE/evidence"/stream-[1-4].json > "$STATE/evidence/restarts.json"
b2_lab_end
