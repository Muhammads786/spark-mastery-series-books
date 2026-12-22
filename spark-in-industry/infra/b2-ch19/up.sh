#!/usr/bin/env bash
# Book 2, Chapter 19, platform lab b2-ch19: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
b2_aws_bucket
for zone in landing bronze silver gold; do aws s3api put-object --bucket "$BUCKET" --key "$zone/" >/dev/null; done
aws s3 cp --recursive "$INPUTS" "s3://$BUCKET/landing/" >/dev/null
aws s3 cp --recursive "$INPUTS" "s3://$BUCKET/bronze/" >/dev/null
CALLER="$(aws sts get-caller-identity --query Arn --output text)"
# An assumed-role session is mapped to its role, because a trust policy names the role and not the session.
case "$CALLER" in
  *:assumed-role/*) CALLER="$(aws iam get-role --role-name "$(cut -d/ -f2 <<<"$CALLER")" --query Role.Arn --output text)";;
esac
sed "s#__OPERATOR_ARN__#$CALLER#g" "$HERE/job-role-trust.json" > "$STATE/trust.json"
sed "s/__BUCKET__/$BUCKET/g" "$HERE/job-role-policy.json" > "$STATE/policy.json"
aws iam create-role --role-name b2-ch19-healix-job --assume-role-policy-document "file://$STATE/trust.json" --tags Key=lab,Value=$LAB Key=book,Value=spark-mastery-book2 >/dev/null
b2_made "role b2-ch19-healix-job"
aws iam put-role-policy --role-name b2-ch19-healix-job --policy-name zones --policy-document "file://$STATE/policy.json"
b2_up_end
