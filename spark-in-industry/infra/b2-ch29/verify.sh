#!/usr/bin/env bash
# Book 2, Chapter 29, platform lab b2-ch29: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch29
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
IN="/Volumes/b2_ch29_prod/bronze/files"; OUT="/Volumes/b2_ch29_prod/gold/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "F3: without READ VOLUME the run failed" b2_evidence f3-failed.json
b2_check "F3: the error names a permission" b2_evidence f3-error.json
b2_check "F3: after the grant came back the run published the reference pack" b2_evidence f3-pack.json
b2_check "F4: the run with the wrong catalog failed" b2_evidence f4-failed.json
b2_check "F4: the error names the mixed-up target" b2_evidence f4-error.json
b2_check "F4: nothing was written to the dev catalog" b2_evidence f4-dev-untouched.json
b2_check "F4: the corrected run published the reference pack" b2_evidence f4-pack.json
b2_verify_end
