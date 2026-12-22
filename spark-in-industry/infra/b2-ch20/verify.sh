#!/usr/bin/env bash
# Book 2, Chapter 20, platform lab b2-ch20: checks the evidence and lists the resources, read only (draft v0.11). Staged, NOT RUN.
set -euo pipefail
LAB=b2-ch20
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
STATE="$HERE/.state"
# shellcheck source=../lib/b2lab.sh
. "$HERE/../lib/b2lab.sh"
b2_need aws jq python3
REGION="${B2_AWS_REGION:-ap-southeast-2}"
INPUTS="${B2_INPUTS:-$HERE/../../fixtures/inputs/ch34}"
ACCOUNT="$(aws sts get-caller-identity --query Account --output text)" || b2_die "the AWS CLI is not signed in"
BUCKET="b2-ch20-lake-$ACCOUNT"
list_databases() { b2_list glue-database '.DatabaseList[]?.Name | select(startswith("b2_ch20"))' aws glue get-databases --region "$REGION" --output json; }
list_jobs() { b2_list glue-job '.JobNames[]? | select(startswith("b2-ch20"))' aws glue list-jobs --region "$REGION" --output json; }
delete_job() { aws glue delete-job --region "$REGION" --job-name "$1" >/dev/null; }
delete_database() { aws glue delete-database --region "$REGION" --name "$1"; }
delete_role() {
  local policy names
  names="$(aws iam list-role-policies --role-name "$1" --output json | jq -r '.PolicyNames[]')" || return 1
  for policy in $names; do aws iam delete-role-policy --role-name "$1" --policy-name "$policy"; done
  aws iam delete-role --role-name "$1"
}
list_lab_resources() {
  list_jobs || return 1
  list_databases || return 1
  b2_aws_common || return 1
}

b2_verify_begin
b2_check "the run succeeded on Glue 6.0" b2_evidence run.json
b2_check "the pack name, counts and SHA-256 values equal Book 1's reference pack" b2_evidence pack.json
b2_check "the tables weekly_pack and quarantine are in the Glue Data Catalog" b2_evidence tables.json
b2_check "the job role has only its own narrow policy" b2_evidence role.json
b2_verify_end
