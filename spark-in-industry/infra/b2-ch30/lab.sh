#!/usr/bin/env bash
# Book 2, Chapter 30, platform lab b2-ch30: carries out the lab steps and saves the evidence (draft v0.12). Staged, NOT RUN.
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

# save_error RUN_RECORD EVIDENCE_FILE: the error text of the task that failed in this run
save_error() {
  local task
  task="$(jq -er '[.tasks[] | select(.state.result_state == "FAILED")][-1].run_id' "$STATE/evidence/$1")" || b2_die "no failed task in $1"
  databricks jobs get-run-output "$task" --output json | jq '{error: ((.error // "") + " " + (.error_trace // "") + " " + (.logs // ""))}' > "$STATE/evidence/$2"
}
# one_incident NAME: true when lab.sh was started without a list, or when NAME is in the list
ONLY=" $* "
one_incident() { [ "$ONLY" = "  " ] || [[ "$ONLY" == *" $1 "* ]]; }
ops_run() { b2_dbx_run b2-ch30-ops "$1-$2-run.json" "{\"incident\": \"$3\", \"phase\": \"$2\"}"; b2_dbx_fetch "$ROOT/evidence/$1-$2" "$1-$2.json"; }
stream_run() { b2_dbx_run b2-ch30-events "f6-$1-run.json" "$(jq -n --arg e "f6-$1" --argjson p "$2" '$p + {evidence: $e}')"; b2_dbx_fetch "$ROOT/evidence/f6-$1" "f6-$1.json"; }
refresh_run() { b2_dbx_run b2-ch30-refresh "f7-$1-run.json" "$(jq -n --arg e "f7-$1" --argjson p "$2" '$p + {evidence: $e}')"; b2_dbx_fetch "$ROOT/evidence/f7-$1" "f7-$1.json"; }
# start_refresh PARAMETERS: starts a run and prints its id without waiting
start_refresh() {
  jq -n --argjson id "$(b2_job_id b2-ch30-refresh)" --argjson p "$1" '{job_id: $id, job_parameters: $p}' > "$STATE/refresh-request.json"
  databricks jobs run-now --no-wait --json "@$STATE/refresh-request.json" --output json | jq -er .run_id
}
# wait_run RUN_ID FILE: waits for the end of a run that start_refresh started
wait_run() {
  local tries=0
  while :; do
    databricks jobs get-run "$1" --output json > "$STATE/$2" || b2_die "run $1 cannot be read"
    case "$(jq -r .state.life_cycle_state "$STATE/$2")" in TERMINATED|SKIPPED|INTERNAL_ERROR) return 0;; esac
    tries=$((tries + 1)); [ "$tries" -lt 120 ] || b2_die "run $1 is still active"
    sleep 10
  done
}
# compare_runs FIRST SECOND EVIDENCE_FILE: did the second run start its task before the first one ended?
compare_runs() {
  jq -n --slurpfile a "$STATE/$1" --slurpfile b "$STATE/$2" '{first: $a[0].state, second: $b[0].state,
    overlapped: ($b[0].state.life_cycle_state == "TERMINATED" and ($b[0].tasks[0].start_time // $b[0].start_time) < $a[0].end_time)}' > "$STATE/evidence/$3"
}

b2_lab_begin
if one_incident F5; then
  for phase in baseline inject recover negative; do ops_run f5 "$phase" F5; done
  save_error f5-negative-run.json f5-negative-error.json
fi

if one_incident F6; then
  # Baseline: three files are committed. Injection: the checkpoint disappears while two more files wait.
  stream_run baseline '{}'
  databricks fs rm --recursive "dbfs:$ROOT/checkpoints/events-v1"
  for n in 04 05; do databricks fs cp --overwrite "$FIX/F6/landing/events-$n.json" "dbfs:$ROOT/F6/landing/events-$n.json"; done
  # The simple restart, carried out on a copy of the table, so that the damage can be measured without harm.
  stream_run inject '{"table": "f6_restart_test", "copy_from": "b2_ch30_lab.ops.f6_events", "checkpoint": "restart-test"}'
  # Negative test: with the control on, a stream without its checkpoint does not start.
  b2_dbx_run b2-ch30-events f6-negative-run.json '{"new_checkpoint": "refuse", "evidence": "f6-negative"}'
  save_error f6-negative-run.json f6-negative-error.json
  # Recovery: a new checkpoint folder, a full replay from the source, and a sink that adds every event once.
  stream_run recover '{"checkpoint": "events-v2", "write": "merge"}'
  databricks fs cp --overwrite "$FIX/F6/after-recovery/events-06.json" "dbfs:$ROOT/F6/landing/events-06.json"
  stream_run continue '{"checkpoint": "events-v2", "write": "merge", "new_checkpoint": "refuse"}'
  stream_run repeat '{"checkpoint": "events-v2", "write": "merge", "new_checkpoint": "refuse"}'
fi

if one_incident F7; then
  JOB="$(b2_job_id b2-ch30-refresh)"
  refresh_run baseline '{"action": "baseline", "run_label": "R-0500", "input_version": "41"}'
  # Injection: the slow run with the older input starts first and writes last.
  SLOW="$(start_refresh '{"action": "write", "run_label": "R-0600", "input_version": "41", "hold_seconds": "420", "evidence": "f7-slow"}')" || b2_die "R-0600 did not start"
  sleep 45
  FAST="$(start_refresh '{"action": "write", "run_label": "R-0700", "input_version": "42", "evidence": "f7-fast"}')" || b2_die "R-0700 did not start"
  wait_run "$SLOW" slow.json; wait_run "$FAST" fast.json
  compare_runs slow.json fast.json f7-overlap.json
  refresh_run inject '{"action": "report"}'
  # Recovery: one run at a time, then the week again from the newest input. It also replaces the lines in the ledger.
  databricks jobs update "$JOB" --json '{"new_settings": {"max_concurrent_runs": 1}}'
  databricks jobs get "$JOB" --output json > "$STATE/evidence/f7-job.json"
  refresh_run recover '{"action": "write", "run_label": "R-0800", "input_version": "42", "fence": "on"}'
  # Negative test 1: two starts again. The platform must not run them together.
  ONE="$(start_refresh '{"action": "write", "run_label": "R-0900", "input_version": "42", "hold_seconds": "180", "fence": "on", "evidence": "f7-first"}')" || b2_die "R-0900 did not start"
  sleep 15
  TWO="$(start_refresh '{"action": "write", "run_label": "R-1000", "input_version": "42", "fence": "on", "evidence": "f7-second"}')" || b2_die "the second start was not accepted"
  wait_run "$ONE" first.json; wait_run "$TWO" second.json
  compare_runs first.json second.json f7-negative-overlap.json
  # Negative test 2: a late run with the older input must be refused, and the table must stay as it is.
  refresh_run negative '{"action": "write", "run_label": "R-0600", "input_version": "41", "fence": "on"}'
  save_error f7-negative-run.json f7-negative-error.json
fi

if one_incident F8; then
  for phase in baseline inject rerun recover negative; do ops_run f8 "$phase" F8; done
  save_error f8-rerun-run.json f8-rerun-error.json
fi

if one_incident F9; then
  for phase in baseline inject recover negative; do ops_run f9 "$phase" F9; done
  save_error f9-negative-run.json f9-negative-error.json
fi

if one_incident F10; then
  for phase in baseline inject recover negative; do ops_run f10 "$phase" F10; done
  save_error f10-negative-run.json f10-negative-error.json
fi
b2_lab_end
