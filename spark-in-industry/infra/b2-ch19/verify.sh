#!/usr/bin/env bash
# Book 2, Chapter 19, platform lab b2-ch19: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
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

b2_verify_begin
b2_check "nine input files with the expected total size are in landing/" b2_evidence landing.json
b2_check "the role has the three statements of Section 19.3 and no more" b2_evidence policy.json
b2_check "the job role read bronze/ and wrote silver/" b2_evidence allowed.json
b2_check "the calls were made as the job role" b2_evidence identity.json
b2_check "deleting from bronze/ was refused" b2_evidence denied-delete.json
b2_check "writing to landing/ was refused" b2_evidence denied-write.json
b2_check "the object that the role tried to delete is still there" b2_evidence bronze-after.json
b2_verify_end
