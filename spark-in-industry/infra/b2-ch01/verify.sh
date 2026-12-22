#!/usr/bin/env bash
# Book 2, Chapter 1, platform lab b2-ch01: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch01
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch01_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
}

b2_verify_begin
b2_check "the volume holds exactly the four zone folders" b2_evidence zones.json
b2_check "the nine files read back from landing/ have the SHA-256 values printed in Section 1.3" b2_evidence landing-hashes.json
b2_verify_end
