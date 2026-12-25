#!/usr/bin/env bash
# Book 2, Chapter 14, platform lab b2-ch14: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
for env in dev prod; do
  # Whatever the deployment made is recorded straight away, even when the deployment or the summary fails,
  # so that down.sh can remove it. Nothing of b2-ch14 existed when up.sh started.
  if (cd "$HERE" && databricks bundle deploy --target "$env"); then deployed=0; else deployed=$?; fi
  b2_record_new job
  b2_record_new workspace-folder
  [ "$deployed" = 0 ] || b2_die "bundle deploy --target $env failed (exit $deployed)"
  (cd "$HERE" && databricks bundle summary --target "$env" --output json) > "$STATE/evidence/summary-$env.json"
  # "databricks bundle deploy" uploads only files that changed locally. down.sh deletes the deployed folder
  # /Shared/b2-ch14, but the local sync snapshot in .databricks still lists src/healix_job.py as uploaded, so a later
  # deploy does not upload it again ("Files: 1 uploaded") and the job fails with "Cannot read the python file ...".
  # Upload the job file to the deployed files folder and check that it is there before the job runs.
  FILES="$(jq -er .workspace.file_path "$STATE/evidence/summary-$env.json")" || b2_die "the $env summary has no workspace.file_path"
  # On Windows, UCRT64 / Git Bash rewrites an argument that starts with "/" into a Windows path before the native
  # databricks.exe sees it (24 December 2026: "Path (C:/Program Files/Git/Workspace/Shared/...) doesn't start with '/'")
  # and leaves "/Shared/..." alone. A second leading slash stops the rewrite: "//Workspace/..." arrives as "/Workspace/...".
  # The bundle summary gives the files folder as /Workspace/Shared/...; workspace mkdirs rejects the leading /Workspace (26 December 2026), so it is removed.
  FILES="${FILES#/Workspace}"
  REMOTE="$FILES/src/healix_job.py"
  case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) REMOTE="/$REMOTE"; RDIR="/$FILES/src" ;; *) RDIR="$FILES/src" ;; esac
  databricks workspace mkdirs "$RDIR" || b2_die "cannot create $FILES/src"
  databricks workspace import "$REMOTE" --file "$HERE/src/healix_job.py" --format RAW --overwrite \
    || b2_die "cannot upload src/healix_job.py to $FILES/src"
  rm -f "$STATE/deployed-healix_job-$env.py"
  databricks workspace export "$REMOTE" --format AUTO --file "$STATE/deployed-healix_job-$env.py" \
    || b2_die "the deployed job file $FILES/src/healix_job.py cannot be read back"
  cmp -s "$HERE/src/healix_job.py" "$STATE/deployed-healix_job-$env.py" \
    || b2_die "the deployed job file $FILES/src/healix_job.py differs from src/healix_job.py"
  echo "deployed job file $FILES/src/healix_job.py is in place and equals src/healix_job.py"
  JOB="$(jq -er .resources.jobs.healix_weekly.id "$STATE/evidence/summary-$env.json")" || b2_die "the $env target has no deployed job"
  awk -v id="$JOB" -v n="weekly-$env" '$1 == "job" && $2 == id && $3 == n { f = 1 } END { exit !f }' "$CREATED" || b2_made "job $JOB weekly-$env"
  b2_dbx_run "weekly-$env" "run-$env.json"
  b2_dbx_fetch "/Volumes/b2_ch14_$env/landing/files/evidence/pack" "pack-$env.json"
  databricks jobs get "$JOB" --output json > "$STATE/evidence/job-$env.json"
done
b2_lab_end
