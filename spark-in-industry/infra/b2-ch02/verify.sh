#!/usr/bin/env bash
# Book 2, Chapter 2, platform lab b2-ch02: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch02
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch02_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "the setup run ended with SUCCESS" b2_evidence setup-run.json
b2_check "the identity job ended with SUCCESS" b2_evidence run.json
b2_check "the job ran as the lab's service principal" b2_evidence identity.json
b2_check "the job read silver.appointments and was refused on restricted.facilities" b2_evidence probe.json
b2_verify_end
