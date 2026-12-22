#!/usr/bin/env bash
# Book 2, Chapter 3, platform lab b2-ch03: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch03
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
ROOT="/Volumes/b2_ch03_lab/libs/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "the job run ended with SUCCESS" b2_evidence run.json
b2_check "the job imported healix_rules 1.0.0 from the volume and recorded the outbound attempt" b2_evidence library.json
b2_verify_end
