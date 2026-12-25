#!/usr/bin/env bash
# Book 2, Chapter 19, platform lab b2-ch19: removes the lab's resources and proves that none is left (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch19
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need aws jq python3
REGION="${B2_AWS_REGION:-ap-southeast-2}"
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)" || b2_die "the AWS CLI is not signed in"
BUCKET="b2-ch19-lake-$ACCOUNT"
delete_role() {
  local policy names
  names="$(aws iam list-role-policies --role-name "$1" --output json | jq -r '.PolicyNames[]')" || return 1
  for policy in $names; do aws iam delete-role-policy --role-name "$1" --policy-name "$policy"; done
  aws iam delete-role --role-name "$1"
}
list_lab_resources() {
  b2_aws_common || return 1
}

b2_down_begin
b2_snapshot
b2_each bucket b2_aws_drop_bucket
b2_each role delete_role
b2_teardown_check
