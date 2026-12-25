#!/usr/bin/env bash
# Book 2, Chapter 28, platform lab b2-ch28: checks the evidence and lists the resources, read only (draft v0.12). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch28
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch28_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "the incident run ended with SUCCESS" b2_evidence incident-run.json
b2_check "the incident run read 0 lines and published an empty pack" b2_evidence incident-pack.json
b2_check "the job's folder had no extract" b2_evidence incident-landing.json
b2_check "the recovery run published the reference pack" b2_evidence recovery-pack.json
b2_check "the guarded run on the empty folder failed" b2_evidence guarded-run.json
b2_check "the history shows success, success, failure in that order" b2_evidence history.json
b2_check "the post-incident report answers all seven questions" b2_evidence post-incident-report.json
b2_verify_end
