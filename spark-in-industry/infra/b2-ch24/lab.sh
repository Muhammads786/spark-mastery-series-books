#!/usr/bin/env bash
# Book 2, Chapter 24, platform lab b2-ch24: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch24
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need az jq python3
SOURCE="${B2_CH23_EVIDENCE:-}"
if [ -z "$SOURCE" ] && [ -d "$HERE/../b2-ch23/.archive" ]; then
  SOURCE="$(find "$HERE/../b2-ch23/.archive" -mindepth 2 -maxdepth 2 -type d -name evidence | sort | tail -n 1)"
fi
delete_fabric() { b2_fabric --method delete --url "$FABRIC_API/v1/workspaces/$1"; }
# This lab creates no cloud resource, so it looks for what Chapter 23 may have left behind.
ch23_groups() { LAB=b2-ch23 b2_az_groups; }
ch23_fabric() { LAB=b2-ch23 b2_fabric_workspaces; }
list_lab_resources() {
  ch23_groups || return 1
  ch23_fabric || return 1
}

b2_lab_begin
jq -n --slurpfile s "$STATE/evidence/synapse-pack.json" --slurpfile f "$STATE/evidence/fabric-pack.json" '
  {same_pack: ($s[0].manifest_sha256 == $f[0].manifest_sha256),
   synapse: {spark: $s[0].spark_version, python: $s[0].python_version, pack: $s[0].pack},
   fabric: {spark: $f[0].spark_version, python: $f[0].python_version, pack: $f[0].pack}}' > "$STATE/evidence/comparison.json"
if [ ! -e "$STATE/evidence/report.json" ]; then cp "$HERE/report-form.json" "$STATE/evidence/report.json"; fi
echo "Fill in $STATE/evidence/report.json from your notes, then run verify.sh."
b2_lab_end
