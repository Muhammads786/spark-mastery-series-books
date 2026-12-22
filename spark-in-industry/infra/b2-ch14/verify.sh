#!/usr/bin/env bash
# Book 2, Chapter 14, platform lab b2-ch14: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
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

b2_verify_begin
b2_check "the dev run ended with SUCCESS" b2_evidence run-dev.json
b2_check "the prod run ended with SUCCESS" b2_evidence run-prod.json
b2_check "the dev job points at dev and its name has the development prefix" b2_evidence job-dev.json
b2_check "the prod job points at prod and its name has no prefix" b2_evidence job-prod.json
b2_check "the pack name, counts and SHA-256 values equal Book 1's reference pack" b2_evidence pack-dev.json
b2_check "the pack name, counts and SHA-256 values equal Book 1's reference pack" b2_evidence pack-prod.json
b2_verify_end
