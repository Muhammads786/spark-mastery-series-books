#!/usr/bin/env bash
# Book 2, Chapter 20, platform lab b2-ch20: creates the lab's resources (draft v0.11). Staged, NOT RUN.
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

b2_up_begin
b2_aws_bucket
aws s3 cp --recursive "$INPUTS" "s3://$BUCKET/landing/" >/dev/null
for f in glue_wrapper.py healix_job.py; do aws s3 cp "$HERE/$f" "s3://$BUCKET/scripts/$f" >/dev/null; done
sed -e "s/__BUCKET__/$BUCKET/g" -e "s/__REGION__/$REGION/g" -e "s/__ACCOUNT__/$ACCOUNT/g" "$HERE/glue-role-policy.json" > "$STATE/policy.json"
aws iam create-role --role-name b2-ch20-glue-job --assume-role-policy-document "file://$HERE/glue-role-trust.json" --tags Key=lab,Value=$LAB Key=book,Value=spark-mastery-book2 >/dev/null
b2_made "role b2-ch20-glue-job"
aws iam put-role-policy --role-name b2-ch20-glue-job --policy-name healix-glue --policy-document "file://$STATE/policy.json"
aws glue create-database --region "$REGION" --database-input '{"Name":"b2_ch20_healix"}' --tags lab=$LAB,book=spark-mastery-book2
b2_made "glue-database b2_ch20_healix"
ROLE_ARN="$(aws iam get-role --role-name b2-ch20-glue-job --query Role.Arn --output text)"
sed -e "s/__BUCKET__/$BUCKET/g" -e "s#__ROLE_ARN__#$ROLE_ARN#g" "$HERE/glue-job.json" > "$STATE/glue-job.json"
# Glue checks the new role when the job is created; the role can take some seconds to become visible.
tries=0
until aws glue create-job --region "$REGION" --cli-input-json "file://$STATE/glue-job.json" >/dev/null; do
  tries=$((tries + 1)); [ "$tries" -lt 6 ] || b2_die "the Glue job was not created"
  sleep 10
done
b2_made "glue-job b2-ch20-weekly-glue"
b2_up_end
