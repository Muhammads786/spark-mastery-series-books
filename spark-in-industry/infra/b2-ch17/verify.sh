#!/usr/bin/env bash
# Book 2, Chapter 17, platform lab b2-ch17: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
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

b2_verify_begin
b2_check "run 1 read 10 events and stored 10" b2_evidence stream-1.json
b2_check "run 2 restarted, read only the 10 new events, and reached 20" b2_evidence stream-2.json
b2_check "run 3 read the 2 redelivered events and stored none of them again" b2_evidence stream-3.json
b2_check "run 4 found nothing to read" b2_evidence stream-4.json
b2_check "all four runs continued the same query from the same checkpoint" b2_evidence restarts.json
b2_verify_end
