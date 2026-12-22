#!/usr/bin/env bash
# Book 2, Chapter 1, platform lab b2-ch01: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
# Read the uploaded files back, so the hashes describe what is stored on the platform and not the local originals.
TMP="$STATE/fetch/landing"; rm -rf "$TMP"; mkdir -p "$TMP"
databricks fs cp --recursive --overwrite "dbfs:$ROOT/landing" "$TMP"
(cd "$TMP" && sha256sum -- *.csv) | jq -R -s '[split("\n")[] | select(length > 0) | capture("^(?<sha>[0-9a-f]{64}) [ *](?<file>.+)$") | "\(.file) \(.sha)"] | sort | {count: length, files: .}' > "$STATE/evidence/landing-hashes.json"
databricks fs ls "dbfs:$ROOT" --output json > "$STATE/zones-raw.json"
jq '{zones: ([.[].name | rtrimstr("/")] | sort)}' "$STATE/zones-raw.json" > "$STATE/evidence/zones.json"
b2_lab_end
