#!/usr/bin/env bash
# Book 2, Chapter 18, platform lab b2-ch18: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch18
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch18_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "the normal run ended with SUCCESS" b2_evidence run-good.json
b2_check "the pack name, counts and SHA-256 values equal Book 1's reference pack" b2_evidence pack.json
b2_check "the run with a missing input ended with FAILED" b2_evidence run-failed.json
b2_check "a failure notification is configured" b2_evidence job.json
b2_check "the run history shows one success and one failure, and an alert record was built from it" b2_evidence history.json
b2_verify_end
