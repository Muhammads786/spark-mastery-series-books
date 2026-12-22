#!/usr/bin/env bash
# Book 2, Chapter 20, platform lab b2-ch20: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
RUN="$(aws glue start-job-run --region "$REGION" --job-name b2-ch20-weekly-glue --query JobRunId --output text)" || b2_die "the job run did not start"
tries=0
while :; do
  aws glue get-job-run --region "$REGION" --job-name b2-ch20-weekly-glue --run-id "$RUN" --output json > "$STATE/evidence/run.json"
  state="$(jq -r .JobRun.JobRunState "$STATE/evidence/run.json")"
  case "$state" in SUCCEEDED|FAILED|STOPPED|TIMEOUT|ERROR|EXPIRED) break;; esac
  tries=$((tries + 1)); [ "$tries" -lt 90 ] || b2_die "run $RUN is still $state"
  sleep 20
done
echo "run $RUN ended: $state"
b2_aws_fetch "s3://$BUCKET/evidence/pack/" pack.json
aws glue get-tables --region "$REGION" --database-name b2_ch20_healix --output json | jq '{tables: ([.TableList[].Name] | sort)}' > "$STATE/evidence/tables.json"
aws iam list-attached-role-policies --role-name b2-ch20-glue-job --output json | jq '{managed_policies: (.AttachedPolicies | length)}' > "$STATE/evidence/role.json"
b2_lab_end
