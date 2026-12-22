#!/usr/bin/env bash
# Book 2, Chapter 21, platform lab b2-ch21: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch21
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need aws jq python3
REGION="${B2_AWS_REGION:-ap-southeast-2}"
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)" || b2_die "the AWS CLI is not signed in"
BUCKET="b2-ch21-lake-$ACCOUNT"
list_clusters() { b2_list emr-cluster '.Clusters[]? | select(.Name | startswith("b2-ch21")) | "\(.Id) \(.Name) \(.Status.State)"' aws emr list-clusters --region "$REGION" --active --output json; }
stop_cluster() { aws emr terminate-clusters --region "$REGION" --cluster-ids "$1"; aws emr wait cluster-terminated --region "$REGION" --cluster-id "$1"; }
list_lab_resources() {
  list_clusters || return 1
  b2_aws_common || return 1
}

b2_verify_begin
b2_check "the cluster used emr-7.14.0 and ended by itself after its steps" b2_evidence cluster.json
b2_check "the Spark step completed" b2_evidence steps.json
b2_check "the pack name, counts and SHA-256 values equal Book 1's reference pack" b2_evidence pack.json
b2_verify_end
