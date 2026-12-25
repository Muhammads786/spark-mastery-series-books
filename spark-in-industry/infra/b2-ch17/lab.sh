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

# When a run failed, the Databricks message is only "Workload failed, see run output for details".
# Save the output of every failed task attempt (error, trace and logs) in evidence/run-<n>-task-output.json and show it,
# so that the cause is in the report. The lab still stops at the missing evidence file; nothing is treated as passed.
b2_ch17_save_failure() {
  local record="$STATE/evidence/$1" out="$STATE/evidence/run-$2-task-output.json" task
  [ "$(jq -r '.state.result_state // ""' "$record")" = FAILED ] || return 0
  : > "$STATE/task-outputs.jsonl"
  for task in $(jq -r '.tasks[]? | select(.state.result_state == "FAILED") | .run_id' "$record"); do
    databricks jobs get-run-output "$task" --output json 2>&1       | jq -c --argjson task "$task" '{task_run_id: $task, error: (.error // null), error_trace: (.error_trace // null), logs: (.logs // null)}'       >> "$STATE/task-outputs.jsonl" 2>/dev/null       || printf '{"task_run_id": %s, "output": "cannot be read"}\n' "$task" >> "$STATE/task-outputs.jsonl"
  done
  jq -s '.' "$STATE/task-outputs.jsonl" > "$out" || cp "$STATE/task-outputs.jsonl" "$out"
  echo "---- task output of the failed run (also saved in .state/evidence/run-$2-task-output.json) ----"
  jq -r '.[] | "task run \(.task_run_id):\n\(.error // "")\n\(.error_trace // "")\n\(.logs // "")"' "$out" 2>/dev/null || cat "$out"
  echo "---- end of task output ----"
}

b2_lab_begin
run_number=1
for file in events-batch-1 events-batch-2 events-batch-3-redelivery; do
  databricks fs cp "$EVENTS/$file.json" "dbfs:$ROOT/landing/events/$file.json"
  b2_dbx_run b2-ch17-events "run-$run_number.json"
  b2_ch17_save_failure "run-$run_number.json" "$run_number"
  b2_dbx_fetch "$ROOT/evidence/stream" "stream-$run_number.json"
  run_number=$((run_number + 1))
done
# A restart with no new file: the checkpoint says that everything has been read.
b2_dbx_run b2-ch17-events run-4.json
b2_ch17_save_failure run-4.json 4
b2_dbx_fetch "$ROOT/evidence/stream" stream-4.json
jq -s '{same_query: ((map(.query_id) | unique | length) == 1)}' "$STATE/evidence"/stream-[1-4].json > "$STATE/evidence/restarts.json"
b2_lab_end
