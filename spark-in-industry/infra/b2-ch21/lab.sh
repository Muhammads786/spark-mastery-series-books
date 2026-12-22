#!/usr/bin/env bash
# Book 2, Chapter 21, platform lab b2-ch21: carries out the lab steps and saves the evidence (draft v0.11). Staged, NOT RUN.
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

b2_lab_begin
sed "s/__BUCKET__/$BUCKET/g" "$HERE/steps.json" > "$STATE/steps.json"
CLUSTER="$(aws emr create-cluster --region "$REGION" --name b2-ch21-healix --release-label "${B2_EMR_RELEASE:-emr-7.14.0}" \
  --applications Name=Spark --instance-groups InstanceGroupType=MASTER,InstanceType=m5.xlarge,InstanceCount=1 \
  --use-default-roles --auto-terminate --auto-termination-policy IdleTimeout=900 --log-uri "s3://$BUCKET/logs/" \
  --steps "file://$STATE/steps.json" --tags "lab=$LAB" book=spark-mastery-book2 --query ClusterId --output text)" || b2_die "the cluster was not created"
b2_made "emr-cluster $CLUSTER b2-ch21-healix"
tries=0
while :; do
  aws emr describe-cluster --region "$REGION" --cluster-id "$CLUSTER" --output json > "$STATE/evidence/cluster.json"
  state="$(jq -r .Cluster.Status.State "$STATE/evidence/cluster.json")"
  case "$state" in TERMINATED|TERMINATED_WITH_ERRORS) break;; esac
  tries=$((tries + 1)); [ "$tries" -lt 120 ] || b2_die "cluster $CLUSTER is still $state; run down.sh"
  sleep 30
done
echo "cluster $CLUSTER ended: $state"
aws emr list-steps --region "$REGION" --cluster-id "$CLUSTER" --output json > "$STATE/evidence/steps.json"
b2_aws_fetch "s3://$BUCKET/evidence/pack/" pack.json
b2_lab_end
