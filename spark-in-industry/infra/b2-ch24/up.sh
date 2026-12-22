#!/usr/bin/env bash
# Book 2, Chapter 24, platform lab b2-ch24: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
for f in synapse-pack.json synapse-run.json fabric-pack.json; do
  [ -s "$SOURCE/$f" ] || b2_die "missing $f: finish the Chapter 23 lab and its down.sh first, or set B2_CH23_EVIDENCE to its evidence folder"
done
cp "$SOURCE/synapse-pack.json" "$SOURCE/synapse-run.json" "$SOURCE/fabric-pack.json" "$STATE/evidence/"
b2_made "local-copy evidence of b2-ch23 (no cloud resource)"
b2_up_end
