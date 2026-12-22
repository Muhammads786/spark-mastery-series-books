#!/usr/bin/env bash
# Book 2, Chapter 19, platform lab b2-ch19: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
aws s3api list-objects-v2 --bucket "$BUCKET" --prefix landing/ --output json | jq '{files: [.Contents[] | select(.Size > 0) | .Key | ltrimstr("landing/")], bytes: ([.Contents[].Size] | add)}' > "$STATE/evidence/landing.json"
aws iam get-role-policy --role-name b2-ch19-healix-job --policy-name zones --output json > "$STATE/evidence/policy.json"
ROLE_ARN="$(aws iam get-role --role-name b2-ch19-healix-job --query Role.Arn --output text)"
# A new role can take some seconds before it can be assumed.
tries=0
until aws sts assume-role --role-arn "$ROLE_ARN" --role-session-name b2-ch19-lab --output json > "$STATE/session.json"; do
  tries=$((tries + 1)); [ "$tries" -lt 12 ] || b2_die "the job role cannot be assumed"
  sleep 10
done
chmod 600 "$STATE/session.json"
as_job() { ( AWS_ACCESS_KEY_ID="$(jq -r .Credentials.AccessKeyId "$STATE/session.json")"; AWS_SECRET_ACCESS_KEY="$(jq -r .Credentials.SecretAccessKey "$STATE/session.json")"
  AWS_SESSION_TOKEN="$(jq -r .Credentials.SessionToken "$STATE/session.json")"; export AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY AWS_SESSION_TOKEN; unset AWS_PROFILE; "$@" ); }
as_job aws sts get-caller-identity --output json > "$STATE/evidence/identity.json"
as_job aws s3api get-object --bucket "$BUCKET" --key bronze/facilities.csv "$STATE/read-by-job.csv" >/dev/null
as_job aws s3api put-object --bucket "$BUCKET" --key silver/lab-check.csv --body "$STATE/read-by-job.csv" >/dev/null
jq -n --arg sha "$(sha256sum "$STATE/read-by-job.csv" | cut -d' ' -f1)" '{read_bronze_sha256: $sha, wrote_silver: true}' > "$STATE/evidence/allowed.json"
b2_expect_denied denied-delete.json "s3:DeleteObject on bronze/" "AccessDenied" as_job aws s3api delete-object --bucket "$BUCKET" --key bronze/facilities.csv
b2_expect_denied denied-write.json "s3:PutObject on landing/" "AccessDenied" as_job aws s3api put-object --bucket "$BUCKET" --key landing/not-allowed.csv --body "$STATE/read-by-job.csv"
rm -f "$STATE/session.json"
aws s3api head-object --bucket "$BUCKET" --key bronze/facilities.csv --output json | jq '{still_there: (.ContentLength > 0)}' > "$STATE/evidence/bronze-after.json"
b2_lab_end
