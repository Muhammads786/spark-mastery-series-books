#!/usr/bin/env bash
# Book 2, Chapter 10, platform lab b2-ch10: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch10
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch10_dev/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_sps || return 1
  b2_dbx_code || return 1
}

b2_verify_begin
b2_check "the setup run ended with SUCCESS" b2_evidence setup-run.json
b2_check "the probe run ended with SUCCESS" b2_evidence run.json
b2_check "the dev identity has USE CATALOG on dev and no grant on prod" b2_evidence grants.json
b2_check "the dev identity read dev and was refused on prod" b2_evidence probe.json
b2_verify_end
