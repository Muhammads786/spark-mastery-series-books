#!/usr/bin/env bash
# Book 2, Chapter 6, platform lab b2-ch06: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch06
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch06_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "the job run ended with SUCCESS" b2_evidence run.json
b2_check "the three tasks succeeded in the order bronze, silver, gold" b2_evidence tasks.json
b2_check "the schedule is present and paused, and overlapping runs are not allowed" b2_evidence job.json
b2_check "the pack name, counts and SHA-256 values equal Book 1's reference pack" b2_evidence pack.json
b2_verify_end
