#!/usr/bin/env bash
# Book 2, Chapter 30, platform lab b2-ch30: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
# F6: a normal run, then the checkpoint disappears, then the stream starts again from the beginning.
b2_dbx_run b2-ch30-events run-1.json
b2_dbx_fetch "$ROOT/evidence/stream" stream-1.json
databricks fs rm --recursive "dbfs:$ROOT/checkpoints/events"
b2_dbx_run b2-ch30-events run-2.json
b2_dbx_fetch "$ROOT/evidence/stream" stream-2.json
jq -s '{new_query: (.[0].query_id != .[1].query_id)}' "$STATE/evidence/stream-1.json" "$STATE/evidence/stream-2.json" > "$STATE/evidence/checkpoint.json"
# F7: a second start while the first run is active. The job allows one run at a time, so the platform must not run both.
JOB="$(b2_job_id b2-ch30-overlap)"
FIRST="$(databricks jobs run-now "$JOB" --no-wait --output json | jq -er .run_id)" || b2_die "the first run did not start"
SECOND="$(databricks jobs run-now "$JOB" --no-wait --output json | jq -er .run_id)" || b2_die "the second start was not accepted"
for pair in "first $FIRST" "second $SECOND"; do
  read -r name run <<<"$pair"; tries=0
  while :; do
    databricks jobs get-run "$run" --output json > "$STATE/overlap-$name.json"
    case "$(jq -r .state.life_cycle_state "$STATE/overlap-$name.json")" in TERMINATED|SKIPPED|INTERNAL_ERROR) break;; esac
    tries=$((tries + 1)); [ "$tries" -lt 90 ] || b2_die "run $run is still active"
    sleep 10
  done
done
jq -n --slurpfile a "$STATE/overlap-first.json" --slurpfile b "$STATE/overlap-second.json" '{first: $a[0].state, second: $b[0].state,
  overlapped: ($b[0].state.life_cycle_state == "TERMINATED" and ($b[0].tasks[0].start_time // $b[0].start_time) < $a[0].end_time)}' > "$STATE/evidence/overlap.json"
# F8: list the leftovers, remove exactly that folder, and list again.
databricks fs ls "dbfs:$ROOT/staging/run-003" --output json | jq '{before: ([.[].name] | sort)}' > "$STATE/leftovers-before.json"
databricks fs rm --recursive "dbfs:$ROOT/staging/run-003"
databricks fs ls "dbfs:$ROOT/staging" --output json | jq '{after: [.[].name]}' > "$STATE/leftovers-after.json"
jq -s add "$STATE/leftovers-before.json" "$STATE/leftovers-after.json" > "$STATE/evidence/leftovers.json"
databricks jobs get "$JOB" --output json > "$STATE/evidence/overlap-job.json"
b2_lab_end
