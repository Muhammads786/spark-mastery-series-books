#!/usr/bin/env bash
# Book 2, Chapter 24, platform lab b2-ch24: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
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

b2_verify_begin
b2_check "both services produced the same pack" b2_evidence comparison.json
b2_check "the pack name, counts and SHA-256 values equal Book 1's reference pack" b2_evidence synapse-pack.json
b2_check "the pack name, counts and SHA-256 values equal Book 1's reference pack" b2_evidence fabric-pack.json
b2_check "the report names a choice, two reasons with sources, a cost note and a condition for a new decision" b2_evidence report.json
b2_verify_end
