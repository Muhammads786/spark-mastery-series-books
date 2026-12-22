#!/usr/bin/env bash
# Book 2, Chapter 21, platform lab b2-ch21: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
# These two roles belong to the account and not to the lab. Create them once with: aws emr create-default-roles
for role in EMR_DefaultRole EMR_EC2_DefaultRole; do aws iam get-role --role-name "$role" >/dev/null || b2_die "missing account role $role"; done
b2_aws_bucket
aws s3 cp --recursive "$INPUTS" "s3://$BUCKET/landing/" >/dev/null
aws s3 cp "$HERE/healix_job.py" "s3://$BUCKET/scripts/healix_job.py" >/dev/null
b2_up_end
