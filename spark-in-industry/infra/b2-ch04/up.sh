#!/usr/bin/env bash
# Book 2, Chapter 4, platform lab b2-ch04: creates the lab's resources (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch04
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need databricks jq python3
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ROOT="/Volumes/b2_ch04_lab/lake/files"
list_lab_resources() {
  b2_dbx_catalogs || return 1
  b2_dbx_jobs || return 1
  b2_dbx_code || return 1
}

b2_up_begin
: "${B2_NODE_TYPE:?set B2_NODE_TYPE to a small node type from: databricks clusters list-node-types}"
# The exact key of the runtime is read from the workspace, so no guessed version string is stored in job.json.
databricks clusters spark-versions --output json > "$STATE/spark-versions.json"
SPARK_VERSION="$(jq -er '[.versions[] | select(.key | test("^18[.]([0-9]+[.])?x-scala2[.]13$")) | select(.name | test("LTS"))] | sort_by(.key) | last | .key' "$STATE/spark-versions.json")" \
  || b2_die "no standard Databricks Runtime 18 LTS key is offered in this workspace; see $STATE/spark-versions.json"
echo "runtime key: $SPARK_VERSION"
cp -R "$HERE/healix_rules" "$STATE/healix_rules"
python3 -m pip wheel --no-deps --wheel-dir "$STATE/dist" "$STATE/healix_rules"
WHEEL=healix_rules-1.0.0-py3-none-any.whl
[ -f "$STATE/dist/$WHEEL" ] || b2_die "the wheel was not built: $WHEEL"
b2_dbx_catalog b2_ch04_lab lake
b2_dbx_zones "$ROOT"
databricks fs mkdir "dbfs:$ROOT/libs"
b2_dbx_inputs "$ROOT/landing"
b2_dbx_upload healix_job.py
databricks fs cp "$STATE/dist/$WHEEL" "dbfs:$ROOT/libs/$WHEEL"
b2_dbx_job job.json "s/__SPARK_VERSION__/$SPARK_VERSION/g" "s/__NODE_TYPE__/$B2_NODE_TYPE/g"
b2_up_end
